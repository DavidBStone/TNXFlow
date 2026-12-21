"""Small adapters for Nextflow control jobs; no worker execution or scheduling."""

import os
import shutil
import sys
from pathlib import Path

from . import WorkflowError
from .artifacts import file_identity, fingerprint, read_json, write_json
from .stages import STAGES, contract


CDM_PHASES = (
    "prep", "partition", "merge_batch_meta", "condition_plan", "condition_assemble",
    "procedure_plan", "procedure_assemble", "measurement_plan", "measurement_assemble",
    "drug_plan", "drug_assemble", "device", "observation_plan", "observation_assemble",
    "finalize_tail",
)
CHECKPOINT_PHASES = {
    "BUILD_CDM": CDM_PHASES,
    "FINAL_OMOP_BUILD": ("package",),
    "OMOP_DQD": ("checks", "import"),
}


def _cleanup_registered(state, stage, protected=()):
    """Caller holds the state lock; never follow staged input symlinks."""
    inventory = state._path(stage).parent / "work.json"
    if not inventory.exists():
        return {"removed_payloads": 0, "pending_tasks": 0}
    retained, pending, removed = {}, set(), 0
    for task, names in read_json(inventory).items():
        try:
            _, payloads = _work_payloads(state, task, names)
        except (WorkflowError, OSError, ValueError) as exc:
            retained[task] = names
            pending.add(task)
            print(f"Work cleanup deferred for {stage}: {exc}", file=sys.stderr)
            continue
        for name, path in zip(names, payloads):
            if any(path == p or path in p.parents or p in path.parents for p in protected):
                retained.setdefault(task, []).append(name)
                continue
            try:
                if path.is_symlink() or not path.is_dir():
                    path.unlink(missing_ok=True)
                else:
                    shutil.rmtree(path)
                removed += 1
            except OSError as exc:
                retained.setdefault(task, []).append(name)
                pending.add(task)
                print(f"Work cleanup deferred for {stage}: {exc}", file=sys.stderr)
    if retained:
        write_json(inventory, retained)
    else:
        inventory.unlink()
    print(f"Work cleanup {stage}: released {removed} private payloads; "
          f"{len(pending)} task directories pending.", file=sys.stderr)
    return {"removed_payloads": removed, "pending_tasks": len(pending)}


def _work_payloads(state, task, payloads):
    root = Path(state.snapshot["resolved"]["nextflow_work_dir"]).resolve()
    task = Path(task).absolute()
    try:
        relative = task.resolve().relative_to(root)
    except ValueError as exc:
        raise WorkflowError("Cleanup task is outside the Nextflow work directory") from exc
    if len(relative.parts) != 2 or task != task.resolve():
        raise WorkflowError("Cleanup requires a private Nextflow task directory")
    result = []
    for name in payloads:
        path = Path(name)
        if path.is_absolute() or not path.parts or any(p in (".", "..") for p in path.parts):
            raise WorkflowError("Cleanup payloads must be relative paths inside the task")
        target = task / path
        if target.parent.resolve() != target.parent:
            raise WorkflowError("Cleanup payload parent must not be a symlink")
        result.append(target)
    return task, result


def register_work(state, stage, task, payloads):
    """Record explicit private payloads; keep them throughout an unfinished stage."""
    payloads = payloads + [name + suffix for name in payloads if name.endswith(".duckdb")
                           for suffix in (".wal", ".tmp")]
    task, _ = _work_payloads(state, task, payloads)
    with state.locked():
        directory = state._path(stage).parent
        if not state._read(stage)["active"]:
            raise WorkflowError("Worker registration requires an active stage")
        inventory = directory / "work.json"
        work = read_json(inventory) if inventory.exists() else {}
        work[str(task)] = sorted(set(work.get(str(task), []) + payloads))
        write_json(inventory, work)
    return {"registered": str(task)}


def cleanup_completed_work(state, stage):
    """Release only registered payloads after committed publication; retry leftovers."""
    try:
        with state.locked():
            current = state._read(stage)
            if current["active"] or not current["success"] or current["latest"]["action"] == "failed":
                return
            result = _cleanup_registered(state, stage)
            if stage in CHECKPOINT_PHASES and not result["pending_tasks"]:
                (state._path(stage).parent / "checkpoint.json").unlink(missing_ok=True)
    except (WorkflowError, OSError, ValueError) as exc:
        print(f"Work cleanup deferred for {stage}: {exc}", file=sys.stderr)


def _checkpoint_files(state, protected):
    """Inventory private checkpoint payloads without querying their contents."""
    files = []
    work_root = Path(state.snapshot["resolved"]["nextflow_work_dir"]).resolve()
    for root in protected:
        try:
            relative = root.relative_to(work_root)
        except ValueError as exc:
            raise WorkflowError("Checkpoint artifact is outside the Nextflow work directory") from exc
        if len(relative.parts) < 3:
            raise WorkflowError("Checkpoint artifacts must belong to a private task")
        _work_payloads(state, work_root.joinpath(*relative.parts[:2]),
                       [str(Path(*relative.parts[2:]))])
        if root.is_symlink() or not root.exists():
            raise WorkflowError(f"Missing or indirect checkpoint artifact: {root}")
        paths = [root]
        if root.is_dir():
            paths = []
            for base, dirs, names in os.walk(root, followlinks=False):
                if any((Path(base) / name).is_symlink() for name in dirs):
                    raise WorkflowError("Checkpoint directories must not contain symlinks")
                paths.extend(Path(base) / name for name in names)
        for path in paths:
            if path.is_symlink() or path.suffix == ".wal":
                raise WorkflowError(f"Invalid checkpoint file: {path}")
            if path.suffix == ".duckdb" and Path(str(path) + ".wal").exists():
                raise WorkflowError(f"Checkpoint database has a WAL: {path}")
            files.append(file_identity(path, allow_empty=True))
    return sorted(files, key=lambda item: item["path"])


def _checkpoint_bundle_files(state, stage, phase, bundle):
    if stage != "BUILD_CDM":
        expected = {"Trinetx_OMOP_final.duckdb"} if stage == "FINAL_OMOP_BUILD" else {"dqd_json", "dqd_csv"}
        if stage == "OMOP_DQD" and phase == "import":
            expected.add("Trinetx_OMOP_final.duckdb")
        sources = bundle.get("sources", {})
        if set(sources) != expected:
            raise WorkflowError(f"Incomplete {stage} checkpoint output set")
        protected = [Path(p).absolute() for p in sources.values()]
        files = _checkpoint_files(state, protected)
        for path in protected:
            file_identity(path)
        return protected, files
    protected = [Path(bundle[key]).absolute() for key in ("assembly", "partition", "batches", "plan", "seeds")
                 if bundle.get(key)]
    protected += [Path(p).absolute() for p in bundle.get("fragments", [])]
    files = _checkpoint_files(state, protected)
    file_identity(Path(bundle["assembly"]) / "work.duckdb")
    return protected, files


def _read_checkpoint(state, stage):
    if stage not in CHECKPOINT_PHASES:
        raise WorkflowError(f"No checkpoint phases configured for {stage}")
    path = state._path(stage).parent / "checkpoint.json"
    if not path.exists():
        return None
    saved = read_json(path)
    core = {k: v for k, v in saved.items() if k not in ("checkpoint_id", "cleanup")}
    if (saved.get("checkpoint_version") != 1 or saved.get("stage") != stage
            or saved.get("phase") not in CHECKPOINT_PHASES[stage]
            or saved.get("checkpoint_id") != fingerprint(core)):
        raise WorkflowError(f"Invalid {stage} checkpoint record")
    return saved


def checkpoint_report_id(state, report_id):
    """Keep DQD report filenames stable across invocations resuming a checkpoint."""
    with state.locked():
        saved = _read_checkpoint(state, "OMOP_DQD")
        return saved["report_id"] if saved else report_id


def resume_cdm(state, gate):
    return resume_checkpoint(state, "BUILD_CDM", gate)


def resume_checkpoint(state, stage, gate):
    """Restore a verified checkpoint bundle without revisiting completed phases."""
    with state.locked():
        active = state._read(stage)["active"]
        if (not active or gate.get("stage") != stage or gate.get("action") != "run"
                or active["record_id"] != gate.get("started_record")
                or active["run_id"] != gate.get("run_id")):
            raise WorkflowError(f"{stage} continuation requires its active stage gate")
        saved = _read_checkpoint(state, stage)
        if not saved:
            bundle = {"sources": gate["contract"]["inputs"]} if stage == "BUILD_CDM" else {}
            if stage == "OMOP_DQD":
                bundle = {"report_id": gate["report_id"]}
            return {"phase": None, "bundle": bundle}
        if saved.get("provenance") != active["provenance"]:
            raise WorkflowError(f"{stage} checkpoint inputs/code/policies differ; explicit migration or restart is required")
        _, files = _checkpoint_bundle_files(state, stage, saved["phase"], saved["bundle"])
        if files != saved["retained_files"]:
            raise WorkflowError(f"{stage} checkpoint files changed; continuation was not started")
        return {"phase": saved["phase"], "bundle": saved["bundle"]}


def checkpoint_cdm(state, phase, bundle):
    return checkpoint_stage(state, "BUILD_CDM", phase, bundle)


def checkpoint_stage(state, stage, phase, bundle):
    """Commit the successor before releasing any obsolete registered payloads."""
    if phase not in CHECKPOINT_PHASES.get(stage, ()):
        raise WorkflowError(f"Unknown {stage} checkpoint phase: {phase}")
    with state.locked():
        active = state._read(stage)["active"]
        if not active or active["run_id"] != state.snapshot["run_id"]:
            raise WorkflowError(f"{stage} checkpoint does not belong to this active invocation")
        provenance = state._provenance(contract(state.snapshot, stage, active.get("report_id")))
        if active["provenance"] != provenance:
            raise WorkflowError(f"{stage} inputs/code/policies changed during execution")
        directory = state._path(stage).parent
        path = directory / "checkpoint.json"
        previous = _read_checkpoint(state, stage)
        if previous:
            if (previous.get("provenance") != provenance
                    or CHECKPOINT_PHASES[stage].index(previous["phase"]) > CHECKPOINT_PHASES[stage].index(phase)):
                raise WorkflowError(f"Cannot replace an incompatible or later {stage} checkpoint")
        bundle = {k: v for k, v in bundle.items() if k != "checkpoint_phase"}
        protected, files = _checkpoint_bundle_files(state, stage, phase, bundle)
        if stage == "OMOP_DQD" and bundle.get("report_id") != active.get("report_id"):
            raise WorkflowError("DQD checkpoint report ID differs from its active gate")
        saved = state._event(stage, "checkpointed", active["run_id"],
            checkpoint_version=1, phase=phase, bundle=bundle, retained_files=files,
            source_snapshot=str(Path(state.snapshot["resolved"]["nextflow_dir"]) / "runs"
                                / state.snapshot["run_id"] / "config.resolved.json"),
            source_started_record=active["record_id"], provenance=provenance)
        if stage == "OMOP_DQD":
            saved["report_id"] = active["report_id"]
        saved["checkpoint_id"] = fingerprint(saved)
        saved["cleanup"] = {"status": "pending"}
        write_json(directory / "records" / (saved["record_id"] + ".json"), saved)
        write_json(path, saved)
        try:
            result = _cleanup_registered(state, stage, protected)
            saved["cleanup"] = {**result, "status": "pending" if result["pending_tasks"] else "complete"}
            write_json(path, saved)
        except (WorkflowError, OSError, ValueError) as exc:
            print(f"{stage} checkpoint cleanup deferred: {exc}", file=sys.stderr)
        return {"phase": phase, "bundle": bundle}


def accept_sequence(state, stages, run_id, reason):
    if not isinstance(reason, str) or not reason.strip():
        raise WorkflowError("Acceptance requires a nonempty reason")
    if not stages or len(set(stages)) != len(stages) or any(stage not in STAGES for stage in stages):
        raise WorkflowError("Acceptance requires distinct valid stages")
    events = []
    for stage in STAGES:
        if stage not in stages:
            continue
        report_id = None
        if stage == "OMOP_DQD":
            # The public launcher selects stages, so identify the latest report
            # generation here. Acceptance still validates its pair and DB import.
            directory = Path(state.snapshot["resolved"]["dqd_output_dir"])
            reports = [p for suffix in ("json", "csv")
                       for p in directory.glob(f"dqd_results_*.{suffix}") if p.is_file()]
            if not reports:
                raise WorkflowError("No DQD reports available for acceptance")
            newest = max(reports, key=lambda p: (p.stat().st_mtime_ns, p.name))
            report_id = newest.stem.removeprefix("dqd_results_")
        events.append(state.accept(stage, run_id, reason, report_id))
    return events


def finish_gate(state, gate, sources):
    if not isinstance(gate, dict) or gate.get("action") != "run":
        raise WorkflowError("Completion requires a run decision from the stage gate")
    stage = gate.get("stage")
    with state.locked():
        active = state._read(stage)["active"]
        if (not active or active["record_id"] != gate.get("started_record")
                or active["run_id"] != gate.get("run_id")
                or active.get("report_id") != gate.get("report_id")):
            raise WorkflowError("Gate does not identify the active stage invocation")
    manifest = state.publish(stage, gate["run_id"], sources,
                             started_record=gate["started_record"])["manifest"]
    cleanup_completed_work(state, stage)
    return manifest


def fail_active(state, run_id, reason, exit_status, task=None):
    if not isinstance(run_id, str) or not run_id.strip():
        raise WorkflowError("Failure recording requires a run ID")
    if not isinstance(reason, str) or not reason.strip() or type(exit_status) is not int or exit_status == 0:
        raise WorkflowError("Failure recording requires a reason and nonzero exit status")
    with state.locked():
        selected = [stage for stage in STAGES
                    if state._read(stage)["active"]
                    and state._read(stage)["active"]["run_id"] == run_id]
    return [state.fail(stage, run_id, reason, exit_status, task) for stage in selected]
