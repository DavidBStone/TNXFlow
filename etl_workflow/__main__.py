"""Command interface for Nextflow's stage control processes."""

import argparse
import json
import sys

from . import WorkflowError
from .artifacts import build_manifest, read_json, write_json
from .stages import STAGES, contract, load_snapshot
from .state import StageState
from .control import (accept_sequence, checkpoint_cdm, checkpoint_report_id, checkpoint_stage,
                      cleanup_completed_work, fail_active, finish_gate, register_work,
                      resume_cdm, resume_checkpoint)
from .artifacts import capacity_report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("command", choices=("contract", "manifest", "plan", "decision", "start", "fail", "complete", "publish", "accept", "reuse", "gate", "accept-sequence", "finish-gate", "fail-active", "storage", "register-work", "cdm-resume", "cdm-checkpoint", "checkpoint-resume", "checkpoint"))
    parser.add_argument("--stage", choices=STAGES)
    parser.add_argument("--report-id")
    parser.add_argument("--run-id")
    parser.add_argument("--reason")
    parser.add_argument("--exit-status", type=int, default=1)
    parser.add_argument("--task")
    parser.add_argument("--phase", help="Completed checkpoint phase")
    parser.add_argument("--bundle", help="JSON file containing checkpoint artifact paths")
    parser.add_argument("--payloads", nargs="+", help="Private task-relative files/directories to release after publication")
    parser.add_argument("--sources", help="JSON object mapping required artifact names to private files")
    parser.add_argument("--upstream", help="Upstream stage's published manifest")
    parser.add_argument("--gate", help="Run decision emitted by the stage gate")
    parser.add_argument("--stages", help="Comma-separated stages for ordered acceptance")
    parser.add_argument("--reuse-output", help="Write reused artifacts when the gate selects reuse")
    parser.add_argument("--output", help="Write the returned JSON atomically to this file")
    args = parser.parse_args(argv)
    try:
        snapshot = load_snapshot(args.snapshot)
        if args.command not in ("plan", "accept-sequence", "finish-gate", "fail-active", "storage") and not args.stage:
            raise WorkflowError(f"{args.command} requires --stage")
        state = StageState(snapshot)
        if args.command == "cdm-resume":
            if args.stage != "BUILD_CDM" or not args.gate:
                raise WorkflowError("cdm-resume requires --stage BUILD_CDM and --gate")
            result = resume_cdm(state, read_json(args.gate))
        elif args.command == "cdm-checkpoint":
            if args.stage != "BUILD_CDM" or not args.phase or not args.bundle:
                raise WorkflowError("cdm-checkpoint requires --stage BUILD_CDM, --phase and --bundle")
            result = checkpoint_cdm(state, args.phase, read_json(args.bundle))
        elif args.command == "checkpoint-resume":
            if not args.gate:
                raise WorkflowError("checkpoint-resume requires --gate")
            result = resume_checkpoint(state, args.stage, read_json(args.gate))
        elif args.command == "checkpoint":
            if not args.phase or not args.bundle:
                raise WorkflowError("checkpoint requires --phase and --bundle")
            result = checkpoint_stage(state, args.stage, args.phase, read_json(args.bundle))
        elif args.command == "register-work":
            if not args.task or not args.payloads:
                raise WorkflowError("register-work requires --task and --payloads")
            result = register_work(state, args.stage, args.task, args.payloads)
        elif args.command == "storage":
            result = capacity_report(snapshot["resolved"])
        elif args.command == "contract":
            result = contract(snapshot, args.stage, args.report_id).to_dict()
        elif args.command == "manifest":
            sources = read_json(args.sources) if args.sources else None
            result = build_manifest(contract(snapshot, args.stage, args.report_id), state.executable, sources)
        elif args.command == "plan":
            result = state.plan()
        elif args.command == "decision":
            result = state.decision(args.stage)
        elif args.command == "start":
            result = state.start(args.stage, args.run_id, args.report_id)
        elif args.command == "fail":
            result = state.fail(args.stage, args.run_id, args.reason, args.exit_status, args.task)
        elif args.command == "complete":
            result = state.complete(args.stage, args.run_id)
        elif args.command == "publish":
            if not args.sources:
                raise WorkflowError("publish requires --sources")
            result = state.publish(args.stage, args.run_id, read_json(args.sources))
        elif args.command == "accept":
            result = state.accept(args.stage, args.run_id, args.reason, args.report_id)
        elif args.command == "gate":
            if args.stage == "OMOP_DQD":
                args.report_id = checkpoint_report_id(state, args.report_id)
            upstream = read_json(args.upstream) if args.upstream and args.stage != "RAW_DEDUP" else None
            result = state.gate(args.stage, args.run_id, args.report_id, upstream)
            if result["action"] == "reuse":
                cleanup_completed_work(state, args.stage)
            if result["action"] == "reuse" and args.reuse_output:
                write_json(args.reuse_output, result["manifest"])
        elif args.command == "accept-sequence":
            stages = [name.strip() for name in args.stages.split(",")] if args.stages else []
            result = accept_sequence(state, stages, args.run_id, args.reason)
        elif args.command == "finish-gate":
            if not args.gate or not args.sources:
                raise WorkflowError("finish-gate requires --gate and --sources")
            result = finish_gate(state, read_json(args.gate), read_json(args.sources))
        elif args.command == "fail-active":
            result = fail_active(state, args.run_id, args.reason, args.exit_status, args.task)
        else:
            result = state.reuse(args.stage)
        if args.output:
            write_json(args.output, result)
        else:
            print(json.dumps(result, indent=2, sort_keys=True))
    except (WorkflowError, OSError, TypeError) as exc:
        print(f"etl-workflow: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
