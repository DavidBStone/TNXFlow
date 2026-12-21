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
    format as format_renderer,
    final_omop_build,
)

DEDUPLICATION_PHASES = deduplication.PHASES
DEDUPLICATION_DOMAINS = tuple(deduplication.DOMAINS)
DUPLICATE_COUNT_DOMAINS = tuple(deduplication.DUPLICATE_COUNT_DEFINITIONS)
BUILD_CDM_PHASES = build_cdm.PHASES
FORMAT_TABLES = format_renderer.TABLES


def _write_output(args: argparse.Namespace, rendered_sql: str) -> None:
    Path(args.output).write_text(rendered_sql)


def _json_object(value: str, label: str) -> dict:
    parsed = json.loads(value)
    if not isinstance(parsed, dict):
        raise RendererError(f"{label} must be a JSON object")
    return parsed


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
        execution_plan=_json_object(args.execution_plan_json, "execution plan"),
        domain_databases=(_json_object(args.domain_databases_json, "domain databases")
                          if args.domain_databases_json else None),
    )
    template = Path(args.template).read_text()
    _write_output(args, deduplication.render_sql(template, settings))


def _render_build_cdm(args: argparse.Namespace) -> None:
    settings = build_cdm.Settings(
        cdm_policies=_json_object(args.cdm_policies_json, "CDM policies"),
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


def _render_format(args: argparse.Namespace) -> None:
    settings = format_renderer.Settings(
        table=args.table,
        csv_path=args.csv,
        output_path=args.parquet_output,
        cdm_policies=json.loads(args.cdm_policies_json),
        threads=args.threads,
        memory_limit=args.memory_limit,
        temp_dir=args.temp_dir,
        max_temp_size=args.max_temp_size,
    )
    template = Path(args.template).read_text()
    _write_output(args, format_renderer.render_sql(template, settings))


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
        "deduplication", help="Render a deduplication SQL phase",
        description="Render one job. Paths and selectors are required only by phases that use them.",
    )
    _add_template_output(parser)
    parser.add_argument("--phase", required=True, choices=DEDUPLICATION_PHASES)
    _add_runtime_settings(parser)
    parser.add_argument("--tnx-dir", default="")
    parser.add_argument("--duplicate-check-db", default="")
    parser.add_argument("--stage-db", default="")
    parser.add_argument(
        "--domain", default="", choices=DEDUPLICATION_DOMAINS
    )
    parser.add_argument("--domain-db", default="")
    parser.add_argument("--domain-databases-json", type=_nonempty,
                        help="Complete domain-to-database map for one ordered merge job")
    parser.add_argument(
        "--duplicate-count-domain",
        default="",
        choices=DUPLICATE_COUNT_DOMAINS,
    )
    parser.add_argument("--lab-count-db", default="")
    parser.add_argument("--procedure-count-db", default="")
    parser.add_argument("--diagnosis-count-db", default="")
    parser.add_argument("--vitals-count-db", default="")
    parser.add_argument("--medication-count-db", default="")
    parser.add_argument("--execution-plan-json", required=True, type=_nonempty)
    parser.set_defaults(handler=_render_deduplication)


def _add_build_cdm_parser(subparsers: argparse._SubParsersAction) -> None:
    parser = subparsers.add_parser(
        "build-cdm", help="Render a CDM-build SQL phase",
        description="Render one job. Paths, policies and selectors are required only by phases that use them.",
    )
    _add_template_output(parser)
    parser.add_argument("--cdm-policies-json", default="{}", type=_nonempty)
    parser.add_argument("--phase", required=True, choices=BUILD_CDM_PHASES)
    _add_runtime_settings(parser)
    parser.add_argument("--tnx-dir", default="")
    parser.add_argument("--source-db", default="")
    parser.add_argument("--vocab-dir", default="")
    parser.add_argument("--partition-db", default="")
    parser.add_argument("--batch-output-dir", default="")
    parser.add_argument(
        "--batch-metadata-output-dir", default=""
    )
    parser.add_argument("--finalize-output-dir", default="")
    parser.add_argument("--batch-count", type=_positive_int)
    parser.add_argument(
        "--batch-remainder", type=_nonnegative_int
    )
    parser.add_argument("--batch-id", type=_nonnegative_int)
    parser.add_argument(
        "--condition-chunk-size", type=_positive_int
    )
    parser.add_argument(
        "--procedure-chunk-size", type=_positive_int
    )
    parser.add_argument(
        "--measurement-chunk-size", type=_positive_int
    )
    parser.add_argument("--drug-chunk-size", type=_positive_int)
    parser.add_argument(
        "--observation-chunk-size", type=_positive_int
    )
    parser.add_argument("--source-table", default="")
    parser.add_argument("--chunk-id", type=_nonnegative_int)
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


def _add_format_parser(subparsers: argparse._SubParsersAction) -> None:
    parser = subparsers.add_parser("format", help="Render one formatted table")
    _add_template_output(parser)
    parser.add_argument("--table", required=True, choices=FORMAT_TABLES)
    parser.add_argument("--csv", required=True, type=_nonempty)
    parser.add_argument("--parquet-output", required=True, type=_nonempty)
    parser.add_argument("--cdm-policies-json", required=True, type=_nonempty)
    _add_runtime_settings(parser)
    parser.set_defaults(handler=_render_format)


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
    _add_format_parser(subparsers)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        args.handler(args)
    except (RendererError, OSError, ValueError) as exc:
        print(f"etl-sql-render: error: {exc}", file=sys.stderr)
        return 2
    return 0
