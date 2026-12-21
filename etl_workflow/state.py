"""Versioned stage state; Nextflow remains responsible for scheduling workers."""

from contextlib import contextmanager
from copy import deepcopy
from datetime import datetime, timezone
import fcntl
import hashlib
import re
from pathlib import Path
import uuid

from . import WorkflowError
from .artifacts import (build_manifest, fingerprint, identities, publication,
                        read_json, recover_publication, validate_artifact, validate_manifest, write_json)
from .stages import STAGES, code_dependencies, contract, require_stage


STATE_VERSION = 1


def workflow_source(text, stage):
    """Follow top-level workflow/process/helper calls without executing Groovy.

    Declarations in main.nf begin at column zero. Entry wiring is shared; its
    referenced stage bodies are followed only from the selected stage workflow.
    """
    if re.search(r"^[ \t]+(?:def\s+\w+\s*\(|(?:process|workflow)\s+\w+\s*\{)", text, re.MULTILINE):
        raise WorkflowError("Nextflow top-level declarations must begin at column zero for stage provenance")
    declarations = list(re.finditer(
        r"^(?:def\s+(\w+)\s*\(|(?:process|workflow)\s+(\w+)\s*\{|workflow\s*(\{))",
        text, re.MULTILINE))
    blocks = {}
    for index, match in enumerate(declarations):
        name = match[1] or match[2] or "__entry__"
        if name in blocks:
            raise WorkflowError(f"Duplicate Nextflow declaration: {name}")
        end = declarations[index + 1].start() if index + 1 < len(declarations) else len(text)
        blocks[name] = text[match.start():end].strip()
    required = {stage, "loadSnapshot", "validateRunOptions", "stageEnabled", "recordInvocationFailure"}
    if not declarations or "__entry__" not in blocks or not required <= blocks.keys():
        raise WorkflowError("Cannot identify required stage declarations in main.nf")
    selected = set()
    pending = set(required)
    while pending:
        name = pending.pop()
        selected.add(name)
        calls = set(re.findall(r"\b([A-Za-z_]\w*)\s*\(", blocks[name])) & blocks.keys()
        pending.update(calls - selected - {"__entry__"})
    return "\n\n".join([text[:declarations[0].start()].strip(), blocks["__entry__"],
                          *(blocks[name] for name in sorted(selected))])


class StageState:
    def __init__(self, snapshot):
        self.snapshot = snapshot
        self.root = Path(snapshot["resolved"]["state_dir"]) / "workflow_v1"
        self.executable = snapshot.get("machine", {}).get("resolved", {}).get("executables", {}).get("duckdb")

    @contextmanager
    def locked(self):
        """Serialize control writes, never worker execution."""
        self.root.mkdir(parents=True, exist_ok=True)
        with (self.root / ".lock").open("a") as handle:
            fcntl.flock(handle, fcntl.LOCK_EX)
            try:
                for stage in STAGES:
                    journal_path = self._path(stage).parent / "publication.json"
                    if journal_path.exists():
                        journal = read_json(journal_path)
                        current = self._read(stage)
                        if not current["active"] and current["success"] and current["success"].get("started_record") == journal["started_record"]:
                            recover_publication(journal_path, committed=True)
                yield
            finally:
                fcntl.flock(handle, fcntl.LOCK_UN)

    def _path(self, stage):
        require_stage(stage)
        return self.root / stage / "current.json"

    def _read(self, stage):
        path = self._path(stage)
        if not path.exists():
            return {"state_version": STATE_VERSION, "stage": stage, "active": None,
                    "latest": None, "success": None, "manifest": None}
        document = read_json(path)
        if not isinstance(document, dict) or document.get("state_version") != STATE_VERSION or document.get("stage") != stage:
            raise WorkflowError(f"Invalid or unsupported state for {stage}")
        if any(key not in document or (document[key] is not None and not isinstance(document[key], dict))
               for key in ("active", "latest", "success", "manifest")):
            raise WorkflowError(f"Incomplete state record for {stage}")
        for key in ("active", "latest", "success"):
            event = document[key]
            if event and (event.get("stage") != stage or not event.get("record_id") or not event.get("action")):
                raise WorkflowError(f"Invalid {key} event for {stage}")
        return document

    def _write(self, document, event):
        # Immutable records preserve acceptance and failure history across later runs.
        directory = self._path(document["stage"]).parent
        write_json(directory / "records" / (event["record_id"] + ".json"), event)
        document["latest"] = event
        write_json(directory / "current.json", document)

    def _event(self, stage, action, run_id, **fields):
        if not isinstance(run_id, str) or not run_id.strip():
            raise WorkflowError("A nonempty invocation/run ID is required")
        return {"state_version": STATE_VERSION, "stage": stage, "action": action,
                "record_id": uuid.uuid4().hex, "run_id": run_id,
                "written_at": datetime.now(timezone.utc).isoformat(), **fields}

    def _provenance(self, definition):
        paths = definition.inputs
        if not paths:
            raise WorkflowError(f"No required inputs selected for {definition.stage}")
        upstream = self._read(definition.upstream) if definition.upstream else None
        producer = upstream["success"]["record_id"] if upstream and upstream["success"] else None
        if definition.stage == "FORMAT_TRINETX" and upstream and upstream["manifest"]:
            published = {entry["path"] for entry in upstream["manifest"]["artifacts"]}
            missing = sorted(set(paths) - published)
            if missing:
                raise WorkflowError("Required formatting CSVs are absent from the published RAW_DEDUP manifest: "
                                    + ", ".join(missing))
        if definition.stage == "OMOP_DQD" and producer:
            # DQD changes this file itself; its input identity is the packaging generation.
            inputs = [{"path": paths[0], "producer_record": producer}]
        else:
            inputs = identities(paths)
        code = []
        workflow = Path(self.snapshot["resolved"]["project_dir"]) / "main.nf"
        for name in code_dependencies(self.snapshot, definition.stage):
            content = (workflow_source(Path(name).read_text(), definition.stage).encode()
                       if Path(name) == workflow else Path(name).read_bytes())
            code.append({"path": name, "sha256": hashlib.sha256(content).hexdigest()})
        settings = dict(definition.settings)
        settings["outputs"] = [spec.path for spec in definition.outputs]
        if definition.stage != "RAW_DEDUP":
            settings["duckdb"] = self.executable
        if definition.stage == "OMOP_DQD":
            settings["rscript"] = self.snapshot.get("machine", {}).get("resolved", {}).get("executables", {}).get("rscript")
        return {"inputs": inputs, "code": code, "settings": settings,
                "upstream_record": producer}

    def _decision(self, stage, include_upstream=True):
        current = self._read(stage)
        index = require_stage(stage)
        if include_upstream and index:
            upstream = self._decision(STAGES[index - 1])
            if upstream["status"] != "FRESH":
                status = "BLOCKED" if upstream["status"] in ("BLOCKED", "RUNNING", "FAILED") else "STALE"
                return {"stage": stage, "status": status,
                        "reason": f"Upstream {upstream['stage']} is {upstream['status']}"}
        if current["active"]:
            return {"stage": stage, "status": "RUNNING", "reason": "Stage has an unfinished start record",
                    "run_id": current["active"]["run_id"]}
        if current["latest"] and current["latest"]["action"] == "failed":
            return {"stage": stage, "status": "FAILED", "reason": current["latest"]["reason"]}
        report_id = current["success"].get("report_id") if current["success"] else None
        if stage == "OMOP_DQD" and not report_id:
            return {"stage": stage, "status": "STALE", "reason": "No accepted or completed DQD report pair"}
        definition = contract(self.snapshot, stage, report_id)
        try:
            provenance = self._provenance(definition)
        except WorkflowError as exc:
            return {"stage": stage, "status": "BLOCKED", "reason": str(exc)}
        if not current["success"]:
            return {"stage": stage, "status": "STALE", "reason": "No versioned completion or acceptance record"}
        try:
            validate_manifest(current["manifest"], definition)
        except WorkflowError as exc:
            return {"stage": stage, "status": "STALE", "reason": str(exc)}
        if current["success"]["provenance"] != provenance:
            return {"stage": stage, "status": "STALE", "reason": "Relevant inputs, code, policies, or upstream results changed"}
        success = current["success"]
        return {"stage": stage, "status": "FRESH",
                "reason": "Manually accepted outputs" if success["action"] == "accepted" else "Completed outputs are current",
                "record_id": success["record_id"], "manifest": current["manifest"]}

    def decision(self, stage):
        with self.locked():
            return self._decision(stage)

    def plan(self):
        with self.locked():
            return [self._decision(stage) for stage in STAGES]

    def _idle(self):
        for stage in STAGES:
            active = self._read(stage)["active"]
            if active:
                raise WorkflowError(f"{stage} already has an unfinished run {active['run_id']}; record its outcome before starting another stage")

    def _upstream_ready(self, definition):
        if definition.upstream:
            decision = self._decision(definition.upstream)
            if decision["status"] != "FRESH":
                raise WorkflowError(f"Upstream {definition.upstream} is {decision['status']}: {decision['reason']}")

    def start(self, stage, run_id, report_id=None):
        with self.locked():
            return self._start(stage, run_id, report_id)

    def _start(self, stage, run_id, report_id=None):
        self._idle()
        definition = contract(self.snapshot, stage, report_id)
        self._upstream_ready(definition)
        provenance = self._provenance(definition)
        current = self._read(stage)
        event = self._event(stage, "started", run_id, report_id=report_id, provenance=provenance)
        if stage in ("RAW_DEDUP", "FORMAT_TRINETX"):
            event["reused_artifacts"] = self._reusable_tables(current, definition, provenance)
        current["active"] = event
        self._write(current, event)
        return event

    def _reusable_tables(self, current, definition, provenance):
        """Reuse independent published tables with unchanged inputs, code and settings."""
        manifest = current["manifest"]
        if not current["success"] or not manifest:
            return {}
        if (manifest.get("manifest_id") != fingerprint({k: v for k, v in manifest.items() if k != "manifest_id"})
                or manifest.get("contract_version") != definition.version
                or manifest.get("stage") != definition.stage):
            return {}
        previous = current["success"]["provenance"]
        settings = lambda p: {k: v for k, v in p["settings"].items() if k != "outputs"}
        if previous["code"] != provenance["code"] or settings(previous) != settings(provenance):
            return {}
        old_inputs = {Path(entry["path"]).name: entry for entry in previous["inputs"]}
        inputs = {Path(entry["path"]).name: entry for entry in provenance["inputs"]}
        entries = {entry["name"]: entry for entry in manifest["artifacts"]}
        reused = {}
        for spec in definition.outputs:
            source = spec.name if definition.stage == "RAW_DEDUP" else spec.name + ".csv"
            if inputs.get(source) != old_inputs.get(source) or spec.name not in entries:
                continue
            try:
                validate_artifact(entries[spec.name], spec)
            except WorkflowError:
                continue
            reused[spec.name] = entries[spec.name]
        return reused

    def gate(self, stage, run_id, report_id=None, upstream_manifest=None):
        """Choose reuse or record a start atomically after the upstream barrier."""
        if not isinstance(run_id, str) or not run_id.strip():
            raise WorkflowError("A nonempty invocation/run ID is required")
        with self.locked():
            index = require_stage(stage)
            if index:
                previous = STAGES[index - 1]
                upstream = self._decision(previous)
                if upstream["status"] != "FRESH":
                    raise WorkflowError(f"Upstream {previous} is {upstream['status']}: {upstream['reason']}")
                upstream_definition = contract(self.snapshot, previous)
                validate_manifest(upstream_manifest, upstream_definition)
                if upstream_manifest["manifest_id"] != upstream["manifest"]["manifest_id"]:
                    raise WorkflowError("Upstream channel does not identify the current published artifacts")
            decision = self._decision(stage)
            if decision["status"] == "FRESH":
                return {"stage": stage, "action": "reuse", "run_id": run_id,
                        "manifest": decision["manifest"]}
            if decision["status"] in ("RUNNING", "BLOCKED"):
                raise WorkflowError(f"Cannot start {stage}: {decision['reason']}")
            event = self._start(stage, run_id, report_id)
            definition = contract(self.snapshot, stage, report_id)
            return {"stage": stage, "action": "run", "run_id": run_id,
                    "report_id": report_id, "started_record": event["record_id"],
                    "inputs": event["provenance"]["inputs"], "code": event["provenance"]["code"],
                    "reused_artifacts": event.get("reused_artifacts", {}),
                    "contract": definition.to_dict()}

    def fail(self, stage, run_id, reason, exit_status=1, task=None):
        if not isinstance(reason, str) or not reason.strip() or type(exit_status) is not int or exit_status == 0:
            raise WorkflowError("Failure requires a reason and a nonzero integer exit status")
        with self.locked():
            current = self._read(stage)
            active = current["active"]
            if not active or active["run_id"] != run_id:
                raise WorkflowError("Failure does not belong to the active stage invocation")
            journal_path = self._path(stage).parent / "publication.json"
            journal = read_json(journal_path) if journal_path.exists() else None
            recover_publication(journal_path)
            if journal and journal.get("parent_state"):
                write_json(self._path("FINAL_OMOP_BUILD"), journal["parent_state"])
            event = self._event(stage, "failed", run_id, reason=reason, exit_status=exit_status,
                                task=task, started_record=active["record_id"])
            current["active"] = None
            self._write(current, event)
            return event

    def _finish(self, current, definition, run_id, action, provenance, manifest, reason=None):
        event = self._event(definition.stage, action, run_id, report_id=definition.report_id,
                            reason=reason, provenance=provenance, manifest=manifest,
                            started_record=current["active"]["record_id"] if current["active"] else None)
        current["active"] = None
        current["success"] = event
        current["manifest"] = manifest
        self._write(current, event)
        return event

    def complete(self, stage, run_id):
        """Record already-installed outputs; private publication is handled separately."""
        with self.locked():
            current = self._read(stage)
            active = current["active"]
            if not active or active["run_id"] != run_id:
                raise WorkflowError("Completion does not belong to the active stage invocation")
            definition = contract(self.snapshot, stage, active.get("report_id"))
            provenance = self._provenance(definition)
            if provenance != active["provenance"]:
                raise WorkflowError("Inputs, code, or policies changed during stage execution")
            self._upstream_ready(definition)
            manifest = build_manifest(definition, self.executable, provenance=provenance)
            return self._finish(current, definition, run_id, "completed", provenance, manifest)

    def _dqd_update(self, manifest, run_id):
        """Record the authorized database replacement without rewriting packaging history."""
        parent = self._read("FINAL_OMOP_BUILD")
        updated = deepcopy(parent["manifest"])
        database = next(entry for entry in manifest["artifacts"] if entry["kind"] == "duckdb")
        for entry in updated["artifacts"]:
            for key in ("path", "size", "mtime_ns"):
                entry[key] = database[key]
        updated["manifest_id"] = fingerprint({k: v for k, v in updated.items() if k != "manifest_id"})
        event = self._event("FINAL_OMOP_BUILD", "dqd_output_update", run_id,
                            packaging_record=parent["success"]["record_id"],
                            dqd_manifest=manifest["manifest_id"], manifest=updated)
        parent["manifest"] = updated
        self._write(parent, event)

    def publish(self, stage, run_id, sources, started_record=None):
        """Install one validated stage output set and commit its completion."""
        with self.locked():
            current = self._read(stage)
            active = current["active"]
            if (not active or active["run_id"] != run_id
                    or (started_record is not None and active["record_id"] != started_record)):
                raise WorkflowError("Publication does not belong to the active stage invocation")
            definition = contract(self.snapshot, stage, active.get("report_id"))
            self._upstream_ready(definition)
            provenance = self._provenance(definition)
            if provenance != active["provenance"]:
                raise WorkflowError("Inputs, code, or policies changed during stage execution")
            journal = self._path(stage).parent / "publication.json"
            parent = self._read("FINAL_OMOP_BUILD") if stage == "OMOP_DQD" else None

            def committed():
                saved = self._read(stage)
                return not saved["active"] and saved["success"] and saved["success"].get("started_record") == active["record_id"]

            try:
                with publication(definition, sources, self.executable, provenance, journal,
                                 active["record_id"], parent, committed,
                                 reused=active.get("reused_artifacts")) as manifest:
                    if self._provenance(definition) != provenance:
                        raise WorkflowError("Inputs changed during publication")
                    if stage == "OMOP_DQD":
                        self._dqd_update(manifest, run_id)
                    result = self._finish(current, definition, run_id, "completed", provenance, manifest)
                return result
            except BaseException:
                if parent is not None and not committed():
                    write_json(self._path("FINAL_OMOP_BUILD"), parent)
                raise

    def accept(self, stage, run_id, reason, report_id=None):
        if not isinstance(reason, str) or not reason.strip():
            raise WorkflowError("Manual acceptance requires a nonempty reason")
        with self.locked():
            self._idle()
            definition = contract(self.snapshot, stage, report_id)
            self._upstream_ready(definition)
            provenance = self._provenance(definition)
            manifest = build_manifest(definition, self.executable, provenance=provenance)
            current = self._read(stage)
            return self._finish(current, definition, run_id, "accepted", provenance, manifest, reason)

    def reuse(self, stage):
        """Return valid published artifacts without changing any acceptance record."""
        with self.locked():
            decision = self._decision(stage)
            if decision["status"] != "FRESH":
                raise WorkflowError(f"Cannot reuse {stage}: {decision['reason']}")
            return decision["manifest"]
