"""Internal interface used by etl_preflight.sh, not a config-file selector."""
import argparse
import subprocess
import sys
from pathlib import Path

from .loaders import load_yaml
from .machine import resolve_machine
from .paths import resolve_paths, validate_source_files
from .policies import resolve_policies
from .deduplication import build_plan, resolve_policy
from .cohort import resolve_cohort
from .snapshot import write_snapshot
from .validation import ConfigurationError


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--launch-dir", required=True)
    args = parser.parse_args()
    root = Path(__file__).resolve().parent.parent
    workflow = root
    config = root / "config"
    path_source = config / "paths.yaml"
    machine_source = config / "machine.yaml"
    policies_source = config / "cdm_policies.yaml"
    deduplication_source = config / "deduplication_policy.yaml"
    cohort_source = config / "cohort.yaml"
    try:
        supplied = load_yaml(path_source)
        resolved = resolve_paths(supplied, args.launch_dir)
        validate_source_files(resolved, workflow)
        print("Path configuration validation passed.", file=sys.stderr)

        machine_supplied = load_yaml(machine_source)
        machine_resolved = resolve_machine(machine_supplied, resolved["temp_dir"], resolved["raw_dir"])
        r_check = subprocess.run(
            [machine_resolved["executables"]["rscript"], "-e",
             'p <- c("DatabaseConnector", "DataQualityDashboard", "duckdb"); '
             'm <- p[!vapply(p, requireNamespace, logical(1), quietly=TRUE)]; '
             'if (length(m)) { cat(paste(m, collapse=", ")); quit(status=1) }'],
            capture_output=True, text=True,
        )
        if r_check.returncode:
            raise ConfigurationError("R dependencies unavailable: " +
                                     (r_check.stdout.strip() or r_check.stderr.strip()
                                      or "configured Rscript failed"))
        print("R dependency validation passed.", file=sys.stderr)
        machine = {
            "source_file": str(machine_source),
            "supplied": machine_supplied,
            "resolved": machine_resolved,
        }
        policies_supplied = load_yaml(policies_source)
        policies_resolved = resolve_policies(policies_supplied)
        policies = {
            "source_file": str(policies_source),
            "supplied": policies_supplied,
            "resolved": policies_resolved,
        }
        deduplication_supplied = load_yaml(deduplication_source)
        deduplication_resolved = resolve_policy(deduplication_supplied)
        deduplication = {
            "source_file": str(deduplication_source),
            "supplied": deduplication_supplied,
            "resolved": deduplication_resolved,
            "plan": build_plan(deduplication_resolved, policies_resolved),
        }
        cohort_provided = cohort_source.exists() or cohort_source.is_symlink()
        cohort_supplied = load_yaml(cohort_source) if cohort_provided else None
        cohort_resolved = resolve_cohort(
            cohort_supplied if cohort_provided else {"config_version": 1, "blocks": []}
        )
        cohort = {
            "source_file": str(cohort_source.resolve()) if cohort_provided else None,
            "provided": cohort_provided,
            "supplied": cohort_supplied,
            "resolved": cohort_resolved,
        }
        target = write_snapshot(path_source, supplied, resolved, args.launch_dir,
                                machine=machine, cdm_policies=policies,
                                deduplication=deduplication, cohort=cohort)
    except (ConfigurationError, OSError, ValueError, ArithmeticError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 2
    print("Machine configuration validation passed.", file=sys.stderr)
    print("CDM policy configuration validation passed.", file=sys.stderr)
    print("Deduplication policy configuration validation passed.", file=sys.stderr)
    if cohort["provided"]:
        print("Cohort date configuration validation passed.", file=sys.stderr)
    else:
        print("Optional cohort.yaml absent; cohort dates will use observation periods.", file=sys.stderr)
    resources = machine_resolved["resources"]
    build_settings = machine_resolved["stages"]["build_cdm"]
    if machine_supplied["stages"]["build_cdm"]["batch_count"] == "auto":
        print(f"CDM batch count: {build_settings['batch_count']} from "
              f"{machine_resolved['detected']['raw_csv_bytes']} raw CSV bytes "
              "(192 MiB per batch).", file=sys.stderr)
    print(f"Machine allocation: {resources['cpus']} logical CPUs; "
          f"{resources['memory'] / 1024**3:.2f} GiB ETL memory; "
          f"{resources['duckdb_memory'] / 1024**3:.2f} GiB DuckDB memory pool.", file=sys.stderr)
    for stage, phases in machine_resolved["task_settings"].items():
        for phase, task in phases.items():
            print(f"Worker {stage}.{phase}: cpus={task['cpus']}; "
                  f"task_memory_bytes={task['memory']}; engine_memory_bytes={task['engine_memory']}; "
                  f"headroom_bytes={task['memory_headroom']}; max_forks={task['max_forks']}; "
                  f"spill_bytes={task['spill_limit']}", file=sys.stderr)
    numa = machine_resolved["numa"]
    print(f"NUMA: {numa['mode']} ({numa['reason']}).", file=sys.stderr)
    for name, error in machine_resolved["detected"]["errors"].items():
        print(f"Detection notice ({name}): {error}", file=sys.stderr)
    print(f"Configuration snapshot: {target}", file=sys.stderr)
    from etl_workflow.artifacts import capacity_report
    for volume in capacity_report(resolved):
        print(f"Storage {volume['name']}: {volume['free_bytes']} bytes free; "
              f"filesystem_device={volume['filesystem_device']}; path={volume['path']}", file=sys.stderr)
    print("Work artifacts are retained until each stage publishes successfully, then cleaned up; "
          "spill limits exclude retained databases and exports. "
          "GNU sort spill is a planning allowance, not an enforced cap.", file=sys.stderr)
    # stdout is a private NUL-delimited protocol, never shell source/eval.
    for value in (str(target), resolved["nextflow_work_dir"],
                  resolved["nextflow_cache_dir"], resolved["nextflow_logs_dir"],
                  machine_resolved["executables"]["nextflow"],
                  machine_resolved["executables"]["java"],
                  str(machine_resolved["resources"]["cpus"]),
                  str(machine_resolved["resources"]["memory"]),
                  machine_resolved["executables"]["bash"]):
        sys.stdout.buffer.write(value.encode() + b"\0")
    return 0


if __name__ == "__main__":
    sys.exit(main())
