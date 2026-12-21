"""Atomic per-invocation snapshots and semantic configuration fingerprints."""
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import tempfile


def fingerprint(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def write_snapshot(source, supplied, resolved, launch_dir, machine=None, cdm_policies=None,
                   deduplication=None, cohort=None):
    root = Path(resolved["nextflow_dir"]) / "runs"
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
    document = {
        "snapshot_version": 1, "config_version": supplied["config_version"],
        "created_at": stamp,
        "source_file": str(Path(source).resolve()), "launch_dir": str(Path(launch_dir).resolve()),
        "supplied": supplied, "resolved": resolved,
        "paths_fingerprint": fingerprint({"config_version": 1, "resolved": resolved}),
    }
    # Keep path and machine sections distinct within one atomic run snapshot.
    if machine is not None:
        document["machine"] = {
            **machine,
            "settings_fingerprint": fingerprint(machine["supplied"]),
            "allocation_fingerprint": fingerprint({
                key: value for key, value in machine["resolved"].items() if key != "detected"
            }),
        }
    if cdm_policies is not None:
        from .policies import POLICY_IDS, STAGE_RULES

        values = cdm_policies["resolved"]
        cumulative = set()
        stage_fingerprints = {}
        for stage in ("FORMAT_TRINETX", "DUPLICATE_CHECK", "DEDUPLICATION",
                      "BUILD_CDM", "FINAL_OMOP_BUILD", "OMOP_DQD"):
            cumulative.update(STAGE_RULES.get(stage, ()))
            stage_fingerprints[stage] = fingerprint({
                "config_version": cdm_policies["supplied"]["config_version"],
                "enabled": {POLICY_IDS[number - 1]: values[POLICY_IDS[number - 1]]
                            for number in sorted(cumulative)},
            })
        document["cdm_policies"] = {
            **cdm_policies,
            "settings_fingerprint": fingerprint({
                "config_version": cdm_policies["supplied"]["config_version"],
                "enabled": values,
            }),
            "stage_fingerprints": stage_fingerprints,
        }
    if deduplication is not None:
        plan = deduplication["plan"]
        action_fingerprint = fingerprint({
            "config_version": deduplication["supplied"]["config_version"],
            "plan": plan,
        })
        document["deduplication"] = {
            **deduplication,
            "settings_fingerprint": fingerprint(deduplication["supplied"]),
            "stage_fingerprints": {
                stage: action_fingerprint
                for stage in ("DEDUPLICATION", "BUILD_CDM", "FINAL_OMOP_BUILD", "OMOP_DQD")
            },
        }
    if cohort is not None:
        settings_fingerprint = fingerprint(cohort["resolved"])
        document["cohort"] = {
            **cohort,
            "settings_fingerprint": settings_fingerprint,
            "stage_fingerprints": {
                "FINAL_OMOP_BUILD": settings_fingerprint,
                "OMOP_DQD": settings_fingerprint,
            },
        }
    if machine is not None and cdm_policies is not None and deduplication is not None and cohort is not None:
        from .workers import snapshot_task_settings

        document["task_settings_version"] = 1
        document["task_settings"] = snapshot_task_settings(document)
    root.mkdir(parents=True, exist_ok=True)
    run = Path(tempfile.mkdtemp(prefix=stamp + "_", dir=root))
    document["run_id"] = run.name
    temporary = run / ".config.resolved.json.tmp"
    target = run / "config.resolved.json"
    try:
        with temporary.open("x", encoding="utf-8") as handle:
            json.dump(document, handle, indent=2, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        temporary.chmod(0o444)
        temporary.replace(target)
    except BaseException:
        temporary.unlink(missing_ok=True)
        run.rmdir()
        raise
    return target
