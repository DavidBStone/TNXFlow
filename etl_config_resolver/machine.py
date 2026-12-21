"""Resolve machine settings and resource allocations; no pipeline execution.

Entry point: resolve_machine(settings, temp_dir), with a resolved scratch path.
The result is a plain dictionary. All resolved memory/spill sizes are integer
bytes; CPU counts are logical CPUs. Detection details explain automatic choices.
"""
from copy import deepcopy
from decimal import Decimal
import math
import os
from pathlib import Path
import re
import shutil
import subprocess

from .validation import ConfigurationError, check_keys

SERIAL = {"threads": "auto_count", "max_threads": "count", "memory": "auto_size"}
PARALLEL = {**SERIAL, "workers": "auto_count", "max_workers": "count"}
DOMAINS = ("condition", "procedure", "measurement", "drug", "observation")
COUNT_WAVES = (("lab", "procedure"), ("diagnosis", "vitals"), ("medication",))
SCHEMA = {
    "config_version": "version",
    "executables": {name: "executable" for name in
                    ("nextflow", "java", "duckdb", "python", "rscript", "bash", "numactl", "time")},
    "resources": {"cpus": "auto_count", "cpu_percent": "percent",
                  "memory": "auto_size", "memory_percent": "percent",
                  "respect_available_memory": "bool",
                  "duckdb_memory_percent": "percent"},
    "numa_mode": "numa",
    "worker_policy": {"target_threads_per_worker": "count", "min_memory_per_worker": "size"},
    "scratch": {"spill_limit": "auto_size", "free_space_percent": "percent"},
    "stages": {
        "raw_dedup": {"sort_threads": "auto_count", "max_threads": "count", "sort_memory": "auto_size",
                      "sort_memory_percent": "percent"},
        "format_trinetx": PARALLEL,
        "duplicate_check": {**SERIAL, "lock_retry_count": "count", "lock_retry_sleep_seconds": "count"},
        "deduplication": {
            "duplicate_counts": {"workers": "auto_count", "max_workers": "count",
                                 **{name: SERIAL for wave in COUNT_WAVES for name in wave}},
            "count_consolidation": SERIAL, "prep": SERIAL, "map": SERIAL,
            "small_domains": PARALLEL, "large_domains": SERIAL, "merge": SERIAL, "finalize": SERIAL,
        },
        "build_cdm": {"batch_count": "auto_count", "serial_phases": SERIAL, "batches": PARALLEL,
                      "finalize": {name: {**PARALLEL, "person_chunk_size": "count"} for name in DOMAINS},
                      "log_duckdb_output": "bool"},
        "final_omop_build": {**SERIAL, "max_temp_size": "size"},
        "omop_dqd": {**SERIAL, "workers": "count", "max_temp_size": "size",
                     "keep_temp": "bool"},
    },
}


def fail(label, message):
    raise ConfigurationError(f"machine.yaml: {label}: {message}")


def size_bytes(value, label):
    match = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)\s*(B|[KMGT]i?B)", str(value), re.IGNORECASE)
    if not match:
        fail(label, 'expected a positive size with units, such as "64GB" or "64GiB"')
    number, unit = match.groups()
    unit = unit.upper()
    exponent = 0 if unit == "B" else "KMGT".index(unit[0]) + 1
    size = int(Decimal(number) * (1024 if "I" in unit else 1000) ** exponent)
    if size < 1:
        fail(label, "size must be at least one byte")
    return size


def display_size(value):
    for unit, divisor in (("TiB", 1024**4), ("GiB", 1024**3), ("MiB", 1024**2), ("KiB", 1024)):
        if value >= divisor:
            return f"{value / divisor:.2f} {unit}"
    return f"{value} B"


def validate(value, schema=SCHEMA, label="settings"):
    """Check every key and type before reading machine information."""
    if isinstance(schema, dict):
        check_keys(value, schema, f"machine.yaml: {label}")
        for key, kind in schema.items():
            validate(value[key], kind, f"{label}.{key}")
        return
    if schema.startswith("auto_"):
        if value == "auto":
            return
        schema = schema[5:]
    if schema == "size":
        size_bytes(value, label)
        return
    valid = {
        "count": lambda: type(value) is int and value > 0,
        "version": lambda: type(value) is int and value == 1,
        "percent": lambda: type(value) in (int, float) and math.isfinite(value) and 0 < value <= 100,
        "bool": lambda: type(value) is bool,
        "numa": lambda: value in ("auto", "off", "interleave"),
        "executable": lambda: isinstance(value, str) and bool(value.strip())
            and not any(c in value for c in ('\0', '\n', '\r', '$', '`', '~'))
            and ("/" not in value or Path(value).is_absolute()),
    }[schema]()
    if not valid:
        fail(label, f"invalid {schema} value: {value!r}")


def resolve_executables(settings):
    """Freeze configured command names to absolute paths before starting Nextflow."""
    resolved = {}
    for name, value in settings.items():
        command = shutil.which(value)
        # NUMA auto/off can run without numactl; resolve_numa handles that case.
        if command is None and name != "numactl":
            fail(f"executables.{name}", f"executable not found or not executable: {value}")
        resolved[name] = str(Path(command).absolute()) if command else value
    sort = shutil.which("sort")
    if not sort:
        fail("executables", "GNU sort is required for raw deduplication")
    resolved["sort"] = str(Path(sort).absolute())
    return resolved


def percent_of(total, percent):
    return int(Decimal(total) * Decimal(str(percent)) / 100)


def cgroup_directories():
    """Find visible CPU/memory cgroup ancestors (Linux v1 or v2).

    Mount roots matter in containers; do not assume /sys/fs/cgroup is the host
    hierarchy. Parent limits can be tighter than the current group's limits.
    """
    groups = [line.split(":", 2) for line in Path("/proc/self/cgroup").read_text().splitlines()]
    mounts = []
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        left, right = line.split(" - ", 1)
        fields, filesystem = left.split(), right.split()
        if filesystem[0] in ("cgroup", "cgroup2"):
            unescape = lambda text: re.sub(r"\\([0-7]{3})", lambda m: chr(int(m[1], 8)), text)
            mounts.append((filesystem[0], Path(unescape(fields[3])),
                           Path(unescape(fields[4])), filesystem[2].split(",")))
    result = []
    for _, controllers, group_path in groups:
        relevant = not controllers or bool({"cpu", "memory"} & set(controllers.split(",")))
        if not relevant:
            continue
        found = False
        for kind, root, mount, options in mounts:
            if (not controllers) != (kind == "cgroup2"):
                continue
            if controllers and not set(controllers.split(",")) & set(options):
                continue
            path = Path(group_path)
            if ".." in path.parts or not path.is_relative_to(root):
                continue
            current = mount / path.relative_to(root)
            while True:
                result.append((kind, current))
                if current == mount:
                    break
                current = current.parent
            found = True
            break
        if not found:
            raise ValueError(f"cannot locate cgroup limits for {group_path}")
    return result


def cpu_capacity(groups):
    capacity = len(os.sched_getaffinity(0))
    for kind, directory in groups:
        quota_file = directory / ("cpu.max" if kind == "cgroup2" else "cpu.cfs_quota_us")
        if not quota_file.exists():
            continue
        if kind == "cgroup2":
            quota, period = quota_file.read_text().split()
            if quota == "max":
                continue
        else:
            quota = quota_file.read_text().strip()
            if int(quota) < 0:
                continue
            period = (directory / "cpu.cfs_period_us").read_text().strip()
        capacity = min(capacity, int(quota) / int(period))
    if capacity <= 0:
        raise ValueError("no available logical CPUs")
    return capacity


def memory_capacity(groups):
    info = {}
    for line in Path("/proc/meminfo").read_text().splitlines():
        key, value = line.split(":", 1)
        if key in ("MemTotal", "MemAvailable"):
            info[key] = int(value.split()[0]) * 1024
    total, available = info["MemTotal"], info["MemAvailable"]
    for kind, directory in groups:
        limit_file = directory / ("memory.max" if kind == "cgroup2" else "memory.limit_in_bytes")
        if not limit_file.exists():
            continue
        limit = limit_file.read_text().strip()
        if limit == "max":
            continue
        usage_file = directory / ("memory.current" if kind == "cgroup2" else "memory.usage_in_bytes")
        total = min(total, int(limit))
        available = min(available, max(0, int(limit) - int(usage_file.read_text())))
    return total, min(total, available)


def detect_resources(temp_dir):
    """Read capacity once; retain errors instead of assuming unrestricted RAM/CPU."""
    detected = {"cpus": None, "memory": None, "available_memory": None,
                "scratch_free": None, "errors": {}}
    try:
        groups = cgroup_directories()
    except (OSError, ValueError) as exc:
        groups = None
        detected["errors"]["cgroups"] = str(exc)
    if groups is not None:
        try:
            detected["cpus"] = cpu_capacity(groups)
        except (OSError, ValueError, AttributeError, ZeroDivisionError) as exc:
            detected["errors"]["cpus"] = str(exc)
        try:
            detected["memory"], detected["available_memory"] = memory_capacity(groups)
        except (OSError, ValueError, KeyError) as exc:
            detected["errors"]["memory"] = str(exc)
    try:
        path = Path(temp_dir).resolve()
        while not path.exists():
            path = path.parent
        detected["scratch_free"] = shutil.disk_usage(path).free
    except (OSError, RuntimeError) as exc:
        detected["errors"]["scratch"] = str(exc)
    return detected


def resolve_numa(mode, executable):
    """Probe interleaving on a disposable child, never change this process's policy."""
    result = {"mode": "off", "nodes": [], "reason": "disabled by configuration"}
    if mode == "off":
        return result
    try:
        status = Path("/proc/self/status").read_text().splitlines()
        allowed = next(line.split(":", 1)[1].strip() for line in status if line.startswith("Mems_allowed_list:"))
        nodes = []
        for part in allowed.split(","):
            bounds = [int(n) for n in part.split("-")]
            nodes.extend(range(bounds[0], bounds[-1] + 1))
        result["nodes"] = nodes
        if len(nodes) < 2:
            raise ValueError("fewer than two permitted NUMA nodes")
        command = shutil.which(executable)
        if not command:
            raise ValueError(f"numactl not found: {executable}")
        probe = subprocess.run([command, "--interleave=" + allowed, "/bin/true"],
                               capture_output=True, text=True, timeout=5, check=False)
        if probe.returncode:
            raise ValueError(probe.stderr.strip() or "interleaving is not permitted")
        result.update(mode="interleave", reason="interleaving supported on permitted nodes")
    except (OSError, ValueError, StopIteration, subprocess.TimeoutExpired) as exc:
        result["reason"] = str(exc) or "NUMA topology unavailable"
        if mode == "interleave":
            fail("numa_mode", result["reason"])
    return result


def budget(value, capacity, percent, label, count=False):
    if value == "auto":
        if capacity is None:
            fail(label, "automatic detection failed; provide an explicit value (see detection errors)")
        value = percent_of(capacity, percent)
        if count:
            value = max(1, value)
    else:
        value = value if count else size_bytes(value, label)
    if value < 1:
        fail(label, "no usable capacity remains")
    # A fractional CPU quota still needs one software thread to make progress.
    limit = max(1, math.floor(capacity)) if count and capacity is not None else capacity
    if limit is not None and value > limit:
        requested = str(value) if count else display_size(value)
        available = str(limit) if count else display_size(limit)
        fail(label, f"requested {requested} exceeds available capacity {available}")
    return value


def allocate_jobs(jobs, cpus, memory, spill, label, task_memory=None):
    """Allocate remaining capacity equally, capping automatic thread allocations."""
    resolved = [deepcopy(job) for job in jobs]
    for key, total in (("threads", cpus), ("memory", memory)):
        explicit = [job[key] for job in jobs if job[key] != "auto"]
        requested = sum(v if key == "threads" else size_bytes(v, label) for v in explicit)
        automatic = len(jobs) - len(explicit)
        if requested + automatic > total:
            if key == "memory":
                fail(label, f"concurrent memory request {display_size(requested)} exceeds managed-memory budget {display_size(total)}")
            fail(label, f"concurrent {key} allocations exceed budget {total}")
        share = (total - requested) // automatic if automatic else 0
        if key == "memory" and task_memory is not None:
            reserved = sum((size_bytes(v, label) * task_memory + memory - 1) // memory for v in explicit)
            if reserved + automatic > task_memory:
                fail(label, f"concurrent task memory request {display_size(reserved)}, including headroom, exceeds ETL budget {display_size(task_memory)}")
            if automatic:
                task_share = (task_memory - reserved) // automatic
                share = min(share, task_share * memory // task_memory)
                if share < 1:
                    fail(label, "insufficient memory for worker limits and headroom")
        for job in resolved:
            if job[key] == "auto":
                job[key] = min(share, job["max_threads"]) if key == "threads" else share
            elif key == "memory":
                job[key] = size_bytes(job[key], label)
    for job in resolved:
        job["spill_limit"] = spill // len(jobs)
        if job["spill_limit"] < 1:
            fail(label, "insufficient spill allowance for concurrent workers")
    return resolved


def worker_count(phase, jobs, cpus, memory, policy, label, work_units=None):
    ceiling = min(phase.get("max_workers", cpus), cpus)
    if work_units is not None:
        ceiling = min(ceiling, work_units)
    if phase["workers"] != "auto":
        if phase["workers"] > ceiling:
            fail(label, f"workers exceeds CPU, work-unit, or max_workers ceiling {ceiling}")
        return phase["workers"]
    # Explicit per-worker requests also constrain automatic concurrency.
    threads = max([policy["target_threads_per_worker"]] + [j["threads"] for j in jobs if j["threads"] != "auto"])
    per_worker = max([policy["min_memory_per_worker"]] +
                     [size_bytes(j["memory"], label) for j in jobs if j["memory"] != "auto"])
    return max(1, min(ceiling, cpus // threads, memory // per_worker))


def resolve_machine(settings, temp_dir, raw_dir):
    """Validate settings, detect capacity, and return explicit stage allocations."""
    validate(settings)
    if settings["resources"]["duckdb_memory_percent"] >= 100:
        fail("resources.duckdb_memory_percent", "must be below 100 to reserve task memory headroom")
    if settings["stages"]["raw_dedup"]["sort_memory_percent"] >= 100:
        fail("raw_dedup.sort_memory_percent", "must be below 100 to reserve sort task memory headroom")
    result = deepcopy(settings)
    result["executables"] = resolve_executables(settings["executables"])
    detected = detect_resources(temp_dir)
    result["detected"] = detected
    resources = result["resources"]
    if resources["cpus"] == "auto" and detected["cpus"] is None:
        fail("resources.cpus", f"automatic detection failed: {detected['errors']}; set explicit cpus")
    cpus = budget(resources["cpus"], detected["cpus"], resources["cpu_percent"], "resources.cpus", count=True)
    capacity = detected["memory"]
    if resources["respect_available_memory"]:
        if detected["available_memory"] is None:
            fail("resources.memory", f"available memory detection failed: {detected['errors']}; set explicit memory and disable respect_available_memory to proceed without detection")
        capacity = detected["available_memory"]
    if resources["memory"] == "auto" and capacity is None:
        fail("resources.memory", f"automatic detection failed: {detected['errors']}; set explicit memory")
    memory = budget(resources["memory"], capacity, resources["memory_percent"], "resources.memory")
    pool = percent_of(memory, resources["duckdb_memory_percent"])
    if pool < 1 or pool >= memory:
        fail("resources.duckdb_memory_percent", "budget must leave at least one byte for managed memory and one for headroom")
    resources.update(cpus=cpus, memory=memory, duckdb_memory=pool)
    scratch = result["scratch"]
    if scratch["spill_limit"] == "auto" and detected["scratch_free"] is None:
        fail("scratch.spill_limit", f"automatic detection failed: {detected['errors']}; set an explicit size")
    spill = budget(scratch["spill_limit"], detected["scratch_free"], scratch["free_space_percent"],
                   "scratch.spill_limit")
    scratch["spill_limit"] = spill
    policy = result["worker_policy"]
    policy["min_memory_per_worker"] = size_bytes(policy["min_memory_per_worker"], "worker_policy.min_memory_per_worker")
    result["numa"] = resolve_numa(settings["numa_mode"], result["executables"]["numactl"])
    result["numa_mode"] = result["numa"]["mode"]

    def serial(phase, label):
        phase.update(allocate_jobs([phase], cpus, pool, spill, label, memory)[0])

    def parallel(phase, label, work_units=None):
        workers = worker_count(phase, [phase], cpus, pool, policy, label, work_units)
        while True:
            try:
                allocated = allocate_jobs([phase] * workers, cpus, pool, spill, label, memory)
                below_minimum = phase["memory"] == "auto" and allocated[0]["memory"] < policy["min_memory_per_worker"]
                if not below_minimum or workers == 1 or phase["workers"] != "auto":
                    break
            except ConfigurationError:
                if workers == 1 or phase["workers"] != "auto":
                    raise
            workers -= 1
        phase.update(allocated[0])
        phase["workers"] = workers

    stages = result["stages"]
    raw = stages["raw_dedup"]
    raw["sort_threads"] = budget(raw["sort_threads"], cpus, 100, "raw_dedup.sort_threads", count=True)
    if settings["stages"]["raw_dedup"]["sort_threads"] == "auto":
        raw["sort_threads"] = min(raw["sort_threads"], raw["max_threads"])
    raw["sort_memory"] = budget(raw["sort_memory"], memory, raw["sort_memory_percent"], "raw_dedup.sort_memory")
    parallel(stages["format_trinetx"], "format_trinetx", work_units=13)
    serial(stages["duplicate_check"], "duplicate_check")
    dedup = stages["deduplication"]
    counts = dedup["duplicate_counts"]
    workers = worker_count(counts, [{"threads": "auto", "memory": "auto"}],
                           cpus, pool, policy, "duplicate_counts", work_units=2)
    if counts["workers"] == "auto" and workers == 2:
        try:
            for wave in COUNT_WAVES[:2]:
                jobs = [counts[name] for name in wave]
                allocated = allocate_jobs(jobs, cpus, pool, spill, "duplicate_counts", memory)
                if any(job["memory"] == "auto" and resolved["memory"] < policy["min_memory_per_worker"]
                       for job, resolved in zip(jobs, allocated)):
                    workers = 1
        except ConfigurationError:
            workers = 1
    counts["workers"] = workers
    counts["waves"] = []
    for wave in COUNT_WAVES:
        for start in range(0, len(wave), workers):
            names = list(wave[start:start + workers])
            allocated = allocate_jobs([counts[name] for name in names], cpus, pool, spill,
                                      "duplicate_counts", memory)
            counts.update(zip(names, allocated))
            counts["waves"].append(names)
    parallel(dedup["small_domains"], "deduplication.small_domains", work_units=4)
    for name in ("count_consolidation", "prep", "map", "large_domains", "merge", "finalize"):
        serial(dedup[name], f"deduplication.{name}")
    build = stages["build_cdm"]
    if build["batch_count"] == "auto":
        csv_files = [path for path in Path(raw_dir).glob("*.csv") if path.is_file()]
        if not csv_files:
            fail("build_cdm.batch_count", f"cannot size automatically; no top-level CSV files in {raw_dir}")
        raw_csv_bytes = sum(path.stat().st_size for path in csv_files)
        batch_size_bytes = 192 * 1024**2
        build["batch_count"] = max(1, (raw_csv_bytes + batch_size_bytes - 1) // batch_size_bytes)
        result["detected"]["raw_csv_bytes"] = raw_csv_bytes
    serial(build["serial_phases"], "build_cdm.serial_phases")
    parallel(build["batches"], "build_cdm.batches", work_units=build["batch_count"])
    for name in DOMAINS:
        parallel(build["finalize"][name], f"build_cdm.finalize.{name}")
    for name in ("final_omop_build", "omop_dqd"):
        phase = stages[name]
        if name == "final_omop_build":
            serial(phase, name)
        else:
            parallel(phase, name, work_units=1)
        phase["spill_limit"] = budget(phase["max_temp_size"], spill,
                                      100, f"{name}.max_temp_size")
    from .workers import task_settings

    result["task_settings_version"] = 1
    result["task_settings"] = task_settings(result)
    return result
