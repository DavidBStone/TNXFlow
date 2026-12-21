"""Expose resolved allocations for individual Nextflow worker types."""

from copy import deepcopy

from .machine import DOMAINS, display_size, percent_of
from .policies import POLICY_IDS, STAGE_RULES
from .validation import ConfigurationError


def task_settings(machine):
    """Return per-task requests and engine limits without detecting capacity again.

    Existing stage allocations retain their wrapper interface. Nextflow consumes
    this separate view: memory is its task request, engine_memory is the engine
    limit, and max_forks is the permitted concurrency within a worker group.
    """
    resources = machine["resources"]
    memory = resources["memory"]
    pool = resources["duckdb_memory"]
    stages = machine["stages"]
    result = {stage: {} for stage in (
        "RAW_DEDUP", "FORMAT_TRINETX", "DUPLICATE_CHECK", "DEDUPLICATION",
        "BUILD_CDM", "FINAL_OMOP_BUILD", "OMOP_DQD",
    )}

    def worker(stage, phase, allocation, engine="duckdb", concurrency=1,
               parameters=None, managed_pool=None):
        managed_pool = pool if managed_pool is None else managed_pool
        if managed_pool < 1:
            raise ConfigurationError(f"machine.yaml: {stage}.{phase}: managed-memory pool is empty")
        engine_memory = allocation["memory"]
        requested = (engine_memory * memory + managed_pool - 1) // managed_pool
        engines = ("rscript", "duckdb") if engine == "r" else (engine,)
        executables = {key: machine["executables"].get(key, "sort") if key == "sort"
                       else machine["executables"][key]
                       for key in (*engines, "python", "bash", "time", "numactl")}
        result[stage][phase] = {
            "engine": engine, "cpus": allocation["threads"],
            "threads": allocation["threads"], "memory": requested,
            "engine_memory": engine_memory, "memory_headroom": requested - engine_memory,
            "spill_limit": allocation["spill_limit"], "max_forks": concurrency,
            "executables": executables,
            "numa": {"mode": machine["numa"]["mode"], "nodes": list(machine["numa"]["nodes"])},
            "parameters": deepcopy(parameters or {}),
        }

    raw = stages["raw_dedup"]
    # GNU sort is a standard GNU utility, rather than an additional YAML executable.
    raw_allocation = {"threads": raw["sort_threads"], "memory": raw["sort_memory"],
                      "spill_limit": machine["scratch"]["spill_limit"]}
    raw_pool = percent_of(memory, raw["sort_memory_percent"])
    worker("RAW_DEDUP", "file", raw_allocation, engine="sort", managed_pool=raw_pool,
           parameters={"spill_enforced": False})
    worker("FORMAT_TRINETX", "table", stages["format_trinetx"],
           concurrency=stages["format_trinetx"]["workers"])
    for phase in ("detect", "report"):
        worker("DUPLICATE_CHECK", phase, stages["duplicate_check"])

    dedup = stages["deduplication"]
    counts = dedup["duplicate_counts"]
    for wave_number, wave in enumerate(counts["waves"]):
        for domain in wave:
            worker("DEDUPLICATION", "count_" + domain, counts[domain],
                   concurrency=counts["workers"], parameters={"domain": domain, "wave": wave_number})
    for phase, allocation in {
        "type3_map": "count_consolidation", "consolidate": "count_consolidation",
        "prep": "prep", "type2_map": "map", "large_domain": "large_domains",
        "merge": "merge", "finalize": "finalize",
    }.items():
        worker("DEDUPLICATION", phase, dedup[allocation])
    worker("DEDUPLICATION", "small_domain", dedup["small_domains"],
           concurrency=dedup["small_domains"]["workers"])

    build = stages["build_cdm"]
    for phase in ("prep", "partition", "merge_batch_meta", "device", "finalize_tail"):
        parameters = {"log_duckdb_output": build["log_duckdb_output"]}
        if phase in ("prep", "partition", "merge_batch_meta"):
            parameters["batch_count"] = build["batch_count"]
        worker("BUILD_CDM", phase, build["serial_phases"], parameters=parameters)
    worker("BUILD_CDM", "batch", build["batches"], concurrency=build["batches"]["workers"],
           parameters={"batch_count": build["batch_count"], "log_duckdb_output": build["log_duckdb_output"]})
    for domain in DOMAINS:
        allocation = build["finalize"][domain]
        parameters = {"domain": domain, "person_chunk_size": allocation["person_chunk_size"],
                      "log_duckdb_output": build["log_duckdb_output"]}
        worker("BUILD_CDM", domain + "_plan", build["serial_phases"], parameters=parameters)
        worker("BUILD_CDM", domain + "_chunk", allocation,
               concurrency=allocation["workers"], parameters=parameters)
        worker("BUILD_CDM", domain + "_assemble", build["serial_phases"],
               parameters={"domain": domain, "log_duckdb_output": build["log_duckdb_output"]})
    worker("FINAL_OMOP_BUILD", "package", stages["final_omop_build"])
    dqd = stages["omop_dqd"]
    worker("OMOP_DQD", "run", dqd, engine="r", concurrency=dqd["workers"],
           parameters={"keep_temp": dqd["keep_temp"]})
    validate_task_settings(machine, result)
    return result


def validate_task_settings(machine, tasks):
    """Check every allowed concurrency group against the global budgets."""
    budgets = {"cpus": machine["resources"]["cpus"], "memory": machine["resources"]["memory"],
               "spill_limit": machine["scratch"]["spill_limit"]}

    def check_group(stage, names, multiplier=1):
        entries = [tasks[stage][name] for name in names]
        for key, budget in budgets.items():
            total = sum(entry[key] for entry in entries) * multiplier
            if total > budget:
                requested = str(total) if key == "cpus" else display_size(total)
                available = str(budget) if key == "cpus" else display_size(budget)
                raise ConfigurationError(f"machine.yaml: {stage}.{'+'.join(names)}: concurrent {key} request {requested} exceeds budget {available}")

    for stage, phases in tasks.items():
        for name, entry in phases.items():
            for key in ("cpus", "threads", "memory", "engine_memory", "memory_headroom", "spill_limit", "max_forks"):
                if type(entry[key]) is not int or entry[key] < 1:
                    raise ConfigurationError(f"machine.yaml: {stage}.{name}: {key} must be a positive integer")
            if entry["cpus"] != entry["threads"] or entry["memory_headroom"] != entry["memory"] - entry["engine_memory"]:
                raise ConfigurationError(f"machine.yaml: {stage}.{name}: inconsistent worker allocation")
            if entry["memory_headroom"] <= 0:
                raise ConfigurationError(f"machine.yaml: {stage}.{name}: positive task memory headroom is required")
            # Each count selector runs once per wave; it is not a homogeneous worker pool.
            if not (stage == "DEDUPLICATION" and name.startswith("count_")):
                check_group(stage, [name], entry["max_forks"])
    counts = machine["stages"]["deduplication"]["duplicate_counts"]
    for wave in counts["waves"]:
        check_group("DEDUPLICATION", ["count_" + domain for domain in wave])


def snapshot_task_settings(snapshot):
    """Separate scheduler allocations from stable inputs passed to cached workers.

    File inputs and transformation code remain explicit Nextflow dependencies.
    Launch IDs, snapshot filenames, detection notices, and log locations never
    enter these task inputs. Concurrency ceilings and wave numbers belong to
    scheduling and do not invalidate otherwise unchanged worker computations.
    """
    from .snapshot import fingerprint

    machine = snapshot["machine"]["resolved"]
    if machine.get("task_settings_version") != 1 or "task_settings" not in machine:
        raise ConfigurationError("Snapshot requires version 1 task-specific machine settings")
    validate_task_settings(machine, machine["task_settings"])
    policies = snapshot["cdm_policies"]["resolved"]
    result = {}
    for stage, phases in machine["task_settings"].items():
        result[stage] = {}
        for phase, resolved in phases.items():
            parameters = deepcopy(resolved["parameters"])
            wave = parameters.pop("wave", None)
            allocation = {key: resolved[key] for key in ("cpus", "memory", "memory_headroom", "max_forks")}
            if wave is not None:
                allocation["wave"] = wave
            task_input = {
                "task_settings_version": 1, "stage": stage, "phase": phase,
                **{key: deepcopy(resolved[key]) for key in
                   ("engine", "threads", "engine_memory", "spill_limit", "executables", "numa")},
                "parameters": parameters,
                "policies": {POLICY_IDS[number - 1]: policies[POLICY_IDS[number - 1]]
                             for number in STAGE_RULES.get(stage, ())},
            }
            if stage == "DEDUPLICATION":
                task_input["deduplication_plan"] = deepcopy(snapshot["deduplication"]["plan"])
            if stage == "FINAL_OMOP_BUILD":
                task_input["cohort"] = deepcopy(snapshot["cohort"]["resolved"])
            result[stage][phase] = {"allocation": allocation, "task_input": task_input,
                                    "fingerprint": fingerprint(task_input)}
    return result
