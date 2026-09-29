"""Command-line interface for the stage-specific SQL renderers."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from pathlib import Path

from .common import RendererError
from .renderers import (
    build_cdm,
    deduplication,
    duplicate_check,
    final_omop_build,
)

DEDUPLICATION_PHASES = deduplication.PHASES
DEDUPLICATION_DOMAINS = tuple(deduplication.DOMAINS)
DUPLICATE_COUNT_DOMAINS = tuple(deduplication.DUPLICATE_COUNT_DEFINITIONS)
BUILD_CDM_PHASES = build_cdm.PHASES


def _write_output(args: argparse.Namespace, rendered_sql: str) -> None:
    Path(args.output).write_text(rendered_sql)


def _render_duplicate_check(args: argparse.Namespace) -> None:
    settings = duplicate_check.Settings(
        threads=args.threads,
        memory_limit=args.memory_limit,
        temp_dir=args.temp_dir,
        max_temp_size=args.max_temp_size,
        tnx_dir=args.tnx_dir,
        phase=args.phase,
        patient_aware=args.patient_aware,
        summary_csv=args.summary_csv,
    )
    template = Path(args.template).read_text()
    _write_output(args, duplicate_check.render_sql(template, settings))


def _render_deduplication(args: argparse.Namespace) -> None:
    settings = deduplication.Settings(
        phase=args.phase,
        threads=args.threads,
        memory_limit=args.memory_limit,
        temp_dir=args.temp_dir,
        max_temp_size=args.max_temp_size,
        tnx_dir=args.tnx_dir,
        duplicate_check_db=args.duplicate_check_db,
        stage_db=args.stage_db,
        domain=args.domain,
        domain_db=args.domain_db,
        duplicate_count_domain=args.duplicate_count_domain,
        lab_count_db=args.lab_count_db,
        procedure_count_db=args.procedure_count_db,
        diagnosis_count_db=args.diagnosis_count_db,
        vitals_count_db=args.vitals_count_db,
        medication_count_db=args.medication_count_db,
        execution_plan=json.loads(args.execution_plan_json),
    )
    template = Path(args.template).read_text()
    _write_output(args, deduplication.render_sql(template, settings))


def _render_build_cdm(args: argparse.Namespace) -> None:
    settings = build_cdm.Settings(
        cdm_policies=json.loads(args.cdm_policies_json),
        phase=args.phase,
        threads=args.threads,
        memory_limit=args.memory_limit,
        temp_dir=args.temp_dir,
        max_temp_size=args.max_temp_size,
        tnx_dir=args.tnx_dir,
        source_db=args.source_db,
        vocab_dir=args.vocab_dir,
        partition_db=args.partition_db,
        batch_output_dir=args.batch_output_dir,
        batch_metadata_output_dir=args.batch_metadata_output_dir,
        finalize_output_dir=args.finalize_output_dir,
        batch_count=args.batch_count,
        batch_remainder=args.batch_remainder,
        batch_id=args.batch_id,
        condition_chunk_size=args.condition_chunk_size,
        procedure_chunk_size=args.procedure_chunk_size,
        measurement_chunk_size=args.measurement_chunk_size,
        drug_chunk_size=args.drug_chunk_size,
        observation_chunk_size=args.observation_chunk_size,
        source_table=args.source_table,
        chunk_id=args.chunk_id,
    )
    template = Path(args.template).read_text()
    _write_output(args, build_cdm.render_sql(template, settings))


def _render_final_omop_build(args: argparse.Namespace) -> None:
    settings = final_omop_build.Settings(
        cdm_policies=json.loads(args.cdm_policies_json),
        cohort=json.loads(args.cohort_config_json),
        source_db=args.source_db,
        raw_dir=args.raw_dir,
        vocab_dir=args.vocab_dir,
        output_db=args.output_db,
        run_id=args.run_id,
        threads=args.threads,
        memory_limit=args.memory_limit,
        temp_dir=args.temp_dir,
        max_temp_size=args.max_temp_size,
    )
    template = Path(args.template).read_text()
    _write_output(args, final_omop_build.render_sql(template, settings))


def _nonempty(value: str) -> str:
    if not value:
        raise argparse.ArgumentTypeError("value must not be empty")
    return value


def _positive_int(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be an integer") from exc
    if parsed < 1:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return parsed


def _nonnegative_int(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be an integer") from exc
    if parsed < 0:
        raise argparse.ArgumentTypeError("must be a nonnegative integer")
    return parsed


def _add_template_output(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--template", required=True, type=_nonempty, help="SQL template path"
    )
    parser.add_argument(
        "--output", required=True, type=_nonempty, help="Rendered SQL output path"
    )


def _add_runtime_settings(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--threads", required=True, type=_positive_int)
    parser.add_argument("--memory-limit", required=True, type=_nonempty)
    parser.add_argument("--temp-dir", required=True, type=_nonempty)
    parser.add_argument("--max-temp-size", required=True, type=_nonempty)


def _add_duplicate_check_parser(subparsers: argparse._SubParsersAction) -> None:
    parser = subparsers.add_parser(
        "duplicate-check", help="Render duplicate-check SQL"
    )
    _add_template_output(parser)
    _add_runtime_settings(parser)
    parser.add_argument("--tnx-dir", required=True, type=_nonempty)
    parser.add_argument("--phase", choices=("detect", "counts"), required=True)
    parser.add_argument("--patient-aware", action="store_true")
    parser.add_argument("--summary-csv", required=True, type=_nonempty)
    parser.set_defaults(handler=_render_duplicate_check)


def _add_deduplication_parser(subparsers: argparse._SubParsersAction) -> None:
    parser = subparsers.add_parser(
        "deduplication", help="Render a deduplication SQL phase"
    )
    _add_template_output(parser)
    parser.add_argument("--phase", required=True, choices=DEDUPLICATION_PHASES)
    _add_runtime_settings(parser)
    parser.add_argument("--tnx-dir", required=True, type=_nonempty)
    parser.add_argument("--duplicate-check-db", required=True, type=_nonempty)
    parser.add_argument("--stage-db", required=True, type=_nonempty)
    parser.add_argument(
        "--domain", required=True, choices=DEDUPLICATION_DOMAINS
    )
    parser.add_argument("--domain-db", required=True, type=_nonempty)
    parser.add_argument(
        "--duplicate-count-domain",
        required=True,
        choices=DUPLICATE_COUNT_DOMAINS,
    )
    parser.add_argument("--lab-count-db", required=True, type=_nonempty)
    parser.add_argument("--procedure-count-db", required=True, type=_nonempty)
    parser.add_argument("--diagnosis-count-db", required=True, type=_nonempty)
    parser.add_argument("--vitals-count-db", required=True, type=_nonempty)
    parser.add_argument("--medication-count-db", required=True, type=_nonempty)
    parser.add_argument("--execution-plan-json", required=True, type=_nonempty)
    parser.set_defaults(handler=_render_deduplication)


def _add_build_cdm_parser(subparsers: argparse._SubParsersAction) -> None:
    parser = subparsers.add_parser("build-cdm", help="Render a CDM-build SQL phase")
    _add_template_output(parser)
    parser.add_argument("--cdm-policies-json", required=True)
    parser.add_argument("--phase", required=True, choices=BUILD_CDM_PHASES)
    _add_runtime_settings(parser)
    parser.add_argument("--tnx-dir", required=True, type=_nonempty)
    parser.add_argument("--source-db", required=True, type=_nonempty)
    parser.add_argument("--vocab-dir", required=True, type=_nonempty)
    parser.add_argument("--partition-db", required=True, type=_nonempty)
    parser.add_argument("--batch-output-dir", required=True, type=_nonempty)
    parser.add_argument(
        "--batch-metadata-output-dir", required=True, type=_nonempty
    )
    parser.add_argument("--finalize-output-dir", required=True, type=_nonempty)
    parser.add_argument("--batch-count", required=True, type=_positive_int)
    parser.add_argument(
        "--batch-remainder", required=True, type=_nonnegative_int
    )
    parser.add_argument("--batch-id", required=True, type=_nonnegative_int)
    parser.add_argument(
        "--condition-chunk-size", required=True, type=_positive_int
    )
    parser.add_argument(
        "--procedure-chunk-size", required=True, type=_positive_int
    )
    parser.add_argument(
        "--measurement-chunk-size", required=True, type=_positive_int
    )
    parser.add_argument("--drug-chunk-size", required=True, type=_positive_int)
    parser.add_argument(
        "--observation-chunk-size", required=True, type=_positive_int
    )
    parser.add_argument("--source-table", required=True)
    parser.add_argument("--chunk-id", required=True, type=_nonnegative_int)
    parser.set_defaults(handler=_render_build_cdm)


def _add_final_omop_build_parser(subparsers: argparse._SubParsersAction) -> None:
    parser = subparsers.add_parser(
        "final-omop-build", help="Render final OMOP packaging SQL"
    )
    _add_template_output(parser)
    parser.add_argument("--cdm-policies-json", required=True)
    parser.add_argument("--cohort-config-json", required=True)
    parser.add_argument("--source-db", required=True, type=_nonempty)
    parser.add_argument("--raw-dir", required=True, type=_nonempty)
    parser.add_argument("--vocab-dir", required=True, type=_nonempty)
    parser.add_argument("--output-db", required=True, type=_nonempty)
    parser.add_argument("--run-id", required=True, type=_nonempty)
    _add_runtime_settings(parser)
    parser.set_defaults(handler=_render_final_omop_build)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="etl-sql-render",
        description="Render stage-specific SQL for the TriNetX-to-OMOP ETL pipeline.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)
    _add_duplicate_check_parser(subparsers)
    _add_deduplication_parser(subparsers)
    _add_build_cdm_parser(subparsers)
    _add_final_omop_build_parser(subparsers)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        args.handler(args)
    except (RendererError, OSError, ValueError) as exc:
        print(f"etl-sql-render: error: {exc}", file=sys.stderr)
        return 2
    return 0
