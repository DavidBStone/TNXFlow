"""Internal interface used by etl_preflight.sh, not a config-file selector."""
import argparse
import sys
from pathlib import Path

from .loaders import load_yaml
from .machine import resolve_machine
from .paths import resolve_paths, validate_source_files
from .policies import resolve_policies
from .deduplication import build_plan, resolve_policy
from .snapshot import write_snapshot
from .validation import ConfigurationError


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--launch-dir", required=True)
    args = parser.parse_args()
    root = Path(__file__).resolve().parent.parent
    workflow = root / "nextflow_etl" if (root / "nextflow_etl/main_ETL.nf").is_file() else root
    source = root / "paths.yaml"
    machine_source = root / "machine.yaml"
    policies_source = root / "cdm_policies.yaml"
    deduplication_source = root / "deduplication_policy.yaml"
    try:
        supplied = load_yaml(source)
        resolved = resolve_paths(supplied, args.launch_dir)
        validate_source_files(resolved, workflow)
        print("Path configuration validation passed.", file=sys.stderr)

        machine_supplied = load_yaml(machine_source)
        machine_resolved = resolve_machine(machine_supplied, resolved["temp_dir"])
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
        target = write_snapshot(source, supplied, resolved, args.launch_dir,
                                machine=machine, cdm_policies=policies,
                                deduplication=deduplication)
    except (ConfigurationError, OSError, ValueError, ArithmeticError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 2
    print("Machine configuration validation passed.", file=sys.stderr)
    print("CDM policy configuration validation passed.", file=sys.stderr)
    print("Deduplication policy configuration validation passed.", file=sys.stderr)
    resources = machine_resolved["resources"]
    print(f"Machine allocation: {resources['cpus']} logical CPUs; "
          f"{resources['memory'] / 1024**3:.2f} GiB ETL memory; "
          f"{resources['duckdb_memory'] / 1024**3:.2f} GiB DuckDB memory pool.", file=sys.stderr)
    numa = machine_resolved["numa"]
    print(f"NUMA: {numa['mode']} ({numa['reason']}).", file=sys.stderr)
    for name, error in machine_resolved["detected"]["errors"].items():
        print(f"Detection notice ({name}): {error}", file=sys.stderr)
    print(f"Configuration snapshot: {target}", file=sys.stderr)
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
