"""Render phase-specific CDM-build SQL."""

import re
from dataclasses import dataclass

from ..common import (
    RendererError,
    ensure_no_placeholders,
    marker_positions,
    replace_known_literals,
    replace_regex_once,
    replace_runtime_settings,
    sql_quote,
)


TOP_LEVEL_MARKERS = {
    "common_end": "-- >>> COMMON END",
    "prep": "-- >>> PREP START",
    "partition": "-- >>> PARTITION START",
    "batch": "-- >>> BATCH START",
    "merge_batch_meta": "-- >>> MERGE BATCH META START",
    "finalize": "-- >>> FINALIZE START",
}

FINALIZE_MARKERS = {
    "condition_plan": "-- >>> FINALIZE CONDITION PLAN START",
    "condition_chunk": "-- >>> FINALIZE CONDITION CHUNK START",
    "condition_assemble": "-- >>> FINALIZE CONDITION ASSEMBLE START",
    "procedure_plan": "-- >>> FINALIZE PROCEDURE PLAN START",
    "procedure_chunk": "-- >>> FINALIZE PROCEDURE CHUNK START",
    "procedure_assemble": "-- >>> FINALIZE PROCEDURE ASSEMBLE START",
    "measurement_plan": "-- >>> FINALIZE MEASUREMENT PLAN START",
    "measurement_chunk": "-- >>> FINALIZE MEASUREMENT CHUNK START",
    "measurement_cleanup": "-- >>> FINALIZE MEASUREMENT CLEANUP START",
    "drug_plan": "-- >>> FINALIZE DRUG PLAN START",
    "drug_chunk": "-- >>> FINALIZE DRUG CHUNK START",
    "drug_cleanup": "-- >>> FINALIZE DRUG CLEANUP START",
    "device": "-- >>> FINALIZE DEVICE START",
    "observation_plan": "-- >>> FINALIZE OBSERVATION PLAN START",
    "observation_chunk": "-- >>> FINALIZE OBSERVATION CHUNK START",
    "observation_cleanup": "-- >>> FINALIZE OBSERVATION CLEANUP START",
    "death": "-- >>> FINALIZE DEATH START",
    "episode": "-- >>> FINALIZE EPISODE START",
    "episode_event": "-- >>> FINALIZE EPISODE EVENT START",
    "summary": "-- >>> FINALIZE SUMMARY START",
}

READ_ONLY_CHUNK_PHASES = {
    "condition_chunk",
    "procedure_chunk",
    "measurement_chunk",
    "drug_chunk",
    "observation_chunk",
}

PHASES = (
    "prep",
    "partition",
    "batch",
    "merge_batch_meta",
    *FINALIZE_MARKERS,
    "tail",
)


@dataclass(frozen=True)
class Settings:
    cdm_policies: dict[str, bool]
    phase: str
    threads: int
    memory_limit: str
    temp_dir: str
    max_temp_size: str
    tnx_dir: str
    source_db: str
    vocab_dir: str
    partition_db: str
    batch_output_dir: str
    batch_metadata_output_dir: str
    finalize_output_dir: str
    batch_count: int
    batch_remainder: int
    batch_id: int
    condition_chunk_size: int
    procedure_chunk_size: int
    measurement_chunk_size: int
    drug_chunk_size: int
    observation_chunk_size: int
    source_table: str
    chunk_id: int


def _select_phase(text: str, phase: str) -> str:
    positions = marker_positions(text, TOP_LEVEL_MARKERS)
    common = text[: positions["common_end"]]
    prep_prelude = text[positions["common_end"] : positions["prep"]]
    phases = {
        "prep": common
        + prep_prelude
        + text[positions["prep"] : positions["partition"]],
        "partition": common
        + text[positions["partition"] : positions["batch"]],
        "batch": common
        + text[positions["batch"] : positions["merge_batch_meta"]],
        "merge_batch_meta": common
        + text[positions["merge_batch_meta"] : positions["finalize"]],
    }
    if phase in FINALIZE_MARKERS or phase == "tail":
        finalize = text[positions["finalize"] :]
        finalize_positions = marker_positions(finalize, FINALIZE_MARKERS)
        ordered = sorted(finalize_positions.items(), key=lambda item: item[1])
        finalize_prelude = finalize[: ordered[0][1]]
        spans = {}
        for index, (name, start) in enumerate(ordered):
            end = (
                len(finalize)
                if index == len(ordered) - 1
                else ordered[index + 1][1]
            )
            spans[name] = finalize[start:end]

        runtime_end_marker = "-- Step 1: attach the deduplicated source database"
        runtime_count = common.count(runtime_end_marker)
        if runtime_count != 1:
            raise RendererError(
                f"Expected exactly 1 marker {runtime_end_marker}, "
                f"found {runtime_count}"
            )
        readonly_common = common[: common.index(runtime_end_marker)]
        if phase == "tail":
            phases[phase] = (
                common
                + finalize_prelude
                + spans["death"]
                + spans["episode"]
                + spans["episode_event"]
                + spans["summary"]
            )
        elif phase in READ_ONLY_CHUNK_PHASES:
            phases[phase] = readonly_common + spans[phase]
        else:
            phases[phase] = common + finalize_prelude + spans[phase]

    if phase not in phases:
        raise RendererError(f"Unsupported build-CDM phase: {phase}")
    return phases[phase]


def render_sql(template: str, settings: Settings) -> str:
    text = _select_phase(template, settings.phase)
    text = replace_runtime_settings(
        text,
        threads=settings.threads,
        memory_limit=settings.memory_limit,
        temp_dir=settings.temp_dir,
        max_temp_size=settings.max_temp_size,
    )

    runtime_variables = {
        "partition_db": sql_quote(settings.partition_db),
        "batch_output_dir": sql_quote(settings.batch_output_dir),
        "finalize_output_dir": sql_quote(settings.finalize_output_dir),
        "batch_meta_output_dir": sql_quote(settings.batch_metadata_output_dir),
        "tnx_dir": sql_quote(settings.tnx_dir),
        "src_db": sql_quote(settings.source_db),
        "vocab_dir": sql_quote(settings.vocab_dir),
        "batch_modulus": str(settings.batch_count),
        "batch_remainder": str(settings.batch_remainder),
        "batch_id": str(settings.batch_id),
        "condition_person_chunk_size": str(settings.condition_chunk_size),
        "procedure_person_chunk_size": str(settings.procedure_chunk_size),
        "measurement_person_chunk_size": str(settings.measurement_chunk_size),
        "drug_person_chunk_size": str(settings.drug_chunk_size),
        "observation_person_chunk_size": str(settings.observation_chunk_size),
        "resume_source_table": sql_quote(settings.source_table),
        "resume_chunk_id": str(settings.chunk_id),
        **{f"rule_{number:02d}_enabled": str(settings.cdm_policies[policy_id]).lower()
           for number, policy_id in ((4, "reject_unmapped_or_unsupported_events"),
                                     (6, "reject_negative_days_supply_records"),
                                     (7, "include_trinetx_derived_clinical_events"),
                                     (8, "include_nlp_clinical_events"),
                                     (9, "include_ingredient_only_medications"),
                                     (10, "reject_numeric_measurements_without_units"),
                                     (11, "reject_unmapped_categorical_results"),
                                     (12, "include_resultless_measurements"))},
    }
    for name, value in runtime_variables.items():
        quoted = name not in {
            "batch_modulus",
            "batch_remainder",
            "batch_id",
            "condition_person_chunk_size",
            "procedure_person_chunk_size",
            "measurement_person_chunk_size",
            "drug_person_chunk_size",
            "observation_person_chunk_size",
            "resume_chunk_id",
            *{f"rule_{number:02d}_enabled" for number in (4, 6, 7, 8, 9, 10, 11, 12)},
        }
        rendered_value = f"'{value}'" if quoted else value
        text = replace_regex_once(
            text,
            rf"^SET\s+VARIABLE\s+{re.escape(name)}\s*=.*;$",
            f"SET VARIABLE {name} = {rendered_value};",
            name,
        )

    partition_attach = (
        f"ATTACH '{sql_quote(settings.partition_db)}' AS partitiondb;"
    )
    if settings.phase not in {"prep", "partition"}:
        partition_attach = (
            f"ATTACH '{sql_quote(settings.partition_db)}' "
            "AS partitiondb (READ_ONLY);"
        )
    attach_pattern = r"^ATTACH\s+'__PARTITION_DB__'\s+AS\s+partitiondb.*;$"
    if re.search(attach_pattern, text, flags=re.MULTILINE):
        text = replace_regex_once(
            text, attach_pattern, partition_attach, "partitiondb attach"
        )
    text = replace_known_literals(
        text,
        {
            "__SRC_DB__": sql_quote(settings.source_db),
            "__PARTITION_DB__": sql_quote(settings.partition_db),
        },
    )
    return ensure_no_placeholders(text)
