"""Render phase-specific CDM-build SQL."""

import re
from dataclasses import dataclass, replace

from ..common import (
    RendererError,
    ensure_no_placeholders,
    marker_positions,
    replace_known_literals,
    replace_regex_once,
    replace_runtime_settings,
    require_settings,
    sql_quote,
    validate_runtime_settings,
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

PHASE_ALIASES = {
    "measurement_assemble": "measurement_cleanup",
    "drug_assemble": "drug_cleanup",
    "observation_assemble": "observation_cleanup",
    "finalize_tail": "tail",
}

POLICY_VARIABLES = {
    "rule_04_enabled": "reject_unmapped_or_unsupported_events",
    "rule_06_enabled": "reject_negative_days_supply_records",
    "rule_07_enabled": "include_trinetx_derived_clinical_events",
    "rule_08_enabled": "include_nlp_clinical_events",
    "rule_09_enabled": "include_ingredient_only_medications",
    "rule_10_enabled": "reject_numeric_measurements_without_units",
    "rule_11_enabled": "reject_unmapped_categorical_results",
    "rule_12_enabled": "include_resultless_measurements",
}
CHUNK_SOURCES = {
    "measurement_chunk": ("lab_result", "vitals_signs", "procedure", "diagnosis",
                          "tumor_properties", "tumor", "genomic"),
    "drug_chunk": ("medication_drug", "medication_ingredient", "procedure", "oncology_treatment"),
    "observation_chunk": ("diagnosis", "procedure", "oncology_treatment", "genomic", "lab_result"),
}
PHASE_FIELDS = {
    "prep": ("tnx_dir", "source_db", "vocab_dir", "batch_count"),
    "partition": ("tnx_dir", "source_db", "partition_db"),
    "batch": ("partition_db", "batch_output_dir", "batch_metadata_output_dir",
              "batch_count", "batch_id", "batch_remainder"),
    "merge_batch_meta": ("batch_metadata_output_dir",),
    "device": ("batch_output_dir",),
    "death": (), "episode": ("batch_output_dir",), "episode_event": (),
    "summary": (), "tail": ("batch_output_dir",),
}
PHASE_POLICIES = {
    "prep": tuple(POLICY_VARIABLES),
    "partition": ("rule_07_enabled", "rule_08_enabled", "rule_09_enabled"),
    "batch": ("rule_06_enabled",),
    "device": ("rule_04_enabled",),
}
for _domain in ("condition", "procedure", "measurement", "drug", "observation"):
    for _action in ("plan", "chunk"):
        _phase = f"{_domain}_{_action}"
        PHASE_FIELDS[_phase] = ("batch_output_dir", "finalize_output_dir", f"{_domain}_chunk_size")
        if _action == "chunk":
            PHASE_FIELDS[_phase] += ("chunk_id",)
            if _phase in CHUNK_SOURCES:
                PHASE_FIELDS[_phase] += ("source_table",)
        PHASE_POLICIES[_phase] = (("rule_04_enabled", "rule_10_enabled", "rule_11_enabled", "rule_12_enabled")
                                  if _domain == "measurement" else ("rule_04_enabled",))
    _assemble = f"{_domain}_" + ("assemble" if _domain in ("condition", "procedure") else "cleanup")
    PHASE_FIELDS[_assemble] = ("finalize_output_dir",)

PHASES = (
    "prep",
    "partition",
    "batch",
    "merge_batch_meta",
    *FINALIZE_MARKERS,
    "tail",
    *PHASE_ALIASES,
)


@dataclass(frozen=True)
class Settings:
    phase: str
    threads: int
    memory_limit: str
    temp_dir: str
    max_temp_size: str
    cdm_policies: dict[str, bool] | None = None
    tnx_dir: str = ""
    source_db: str = ""
    vocab_dir: str = ""
    partition_db: str = ""
    batch_output_dir: str = ""
    batch_metadata_output_dir: str = ""
    finalize_output_dir: str = ""
    batch_count: int | None = None
    batch_remainder: int | None = None
    batch_id: int | None = None
    condition_chunk_size: int | None = None
    procedure_chunk_size: int | None = None
    measurement_chunk_size: int | None = None
    drug_chunk_size: int | None = None
    observation_chunk_size: int | None = None
    source_table: str = ""
    chunk_id: int | None = None


def _select_phase(text: str, phase: str) -> str:
    positions = marker_positions(text, TOP_LEVEL_MARKERS)
    if list(positions.values()) != sorted(positions.values()):
        raise RendererError("Build-CDM phase markers are out of order")
    common = text[: positions["common_end"]]
    runtime_end_marker = "-- Step 1: attach the deduplicated source database"
    if common.count(runtime_end_marker) != 1:
        raise RendererError(f"Expected exactly 1 marker {runtime_end_marker}")
    runtime = common[:common.index(runtime_end_marker)]
    prep_prelude = text[positions["common_end"] : positions["prep"]]
    phases = {
        "prep": common
        + prep_prelude
        + text[positions["prep"] : positions["partition"]],
        "partition": runtime
        + "ATTACH '__SRC_DB__' AS srcdb (READ_ONLY);\n"
        + "ATTACH '__PARTITION_DB__' AS partitiondb;\n"
        + text[positions["partition"] : positions["batch"]],
        "batch": runtime
        + "ATTACH '__PARTITION_DB__' AS partitiondb (READ_ONLY);\n"
        + text[positions["batch"] : positions["merge_batch_meta"]],
        "merge_batch_meta": runtime
        + text[positions["merge_batch_meta"] : positions["finalize"]],
    }
    if phase in FINALIZE_MARKERS or phase == "tail":
        finalize = text[positions["finalize"] :]
        finalize_positions = marker_positions(finalize, FINALIZE_MARKERS)
        if list(finalize_positions.values()) != sorted(finalize_positions.values()):
            raise RendererError("Build-CDM finalize markers are out of order")
        ordered = list(finalize_positions.items())
        finalize_prelude = finalize[: ordered[0][1]]
        spans = {}
        for index, (name, start) in enumerate(ordered):
            end = (
                len(finalize)
                if index == len(ordered) - 1
                else ordered[index + 1][1]
            )
            spans[name] = finalize[start:end]

        if phase == "tail":
            phases[phase] = (
                runtime
                + finalize_prelude
                + spans["death"]
                + spans["episode"]
                + spans["episode_event"]
                + spans["summary"]
            )
        else:
            # Preparation persists schemas/macros. Subsequent jobs use that
            # state; chunk jobs create only TEMP tables and private files.
            phases[phase] = runtime + (finalize_prelude if phase == "episode" else "") + spans[phase]

    if phase not in phases:
        raise RendererError(f"Unsupported build-CDM phase: {phase}")
    return phases[phase]


def render_sql(template: str, settings: Settings) -> str:
    settings = replace(settings, phase=PHASE_ALIASES.get(settings.phase, settings.phase))
    if settings.phase not in PHASE_FIELDS:
        raise RendererError(f"Unsupported build-CDM phase: {settings.phase}")
    validate_runtime_settings(settings)
    fields = PHASE_FIELDS[settings.phase]
    require_settings(settings, fields)
    for name in fields:
        value = getattr(settings, name)
        if name.endswith("_size") or name == "batch_count":
            if type(value) is not int or value < 1:
                raise RendererError(f"{name} must be a positive integer")
        elif name in ("batch_id", "batch_remainder", "chunk_id"):
            if type(value) is not int or value < 0:
                raise RendererError(f"{name} must be a nonnegative integer")
        elif not isinstance(value, str) or not value.strip():
            raise RendererError(f"{name} must be nonempty text")
    if settings.phase == "batch":
        if settings.batch_id >= settings.batch_count or settings.batch_remainder >= settings.batch_count:
            raise RendererError("batch_id and batch_remainder must be less than batch_count")
    if settings.phase in CHUNK_SOURCES and settings.source_table not in CHUNK_SOURCES[settings.phase]:
        raise RendererError(f"{settings.phase} source_table must be one of "
                            + ", ".join(CHUNK_SOURCES[settings.phase]))

    policies = settings.cdm_policies if settings.cdm_policies is not None else {}
    if not isinstance(policies, dict):
        raise RendererError("cdm_policies must be a JSON object")
    policy_variables = PHASE_POLICIES.get(settings.phase, ())
    for name in policy_variables:
        policy_id = POLICY_VARIABLES[name]
        if type(policies.get(policy_id)) is not bool:
            raise RendererError(f"{settings.phase} requires boolean policy {policy_id}")

    text = _select_phase(template, settings.phase)
    if settings.phase == "prep":
        # Partitioning owns the writable partition database in a later job.
        text = replace_regex_once(
            text, r"^ATTACH\s+'__PARTITION_DB__'\s+AS\s+partitiondb.*;$",
            "", "partitiondb attach",
        )
    text = replace_runtime_settings(
        text, threads=settings.threads, memory_limit=settings.memory_limit,
        temp_dir=settings.temp_dir, max_temp_size=settings.max_temp_size,
    )

    variable_fields = {
        "partition_db": "partition_db", "batch_output_dir": "batch_output_dir",
        "finalize_output_dir": "finalize_output_dir",
        "batch_meta_output_dir": "batch_metadata_output_dir",
        "tnx_dir": "tnx_dir", "src_db": "source_db", "vocab_dir": "vocab_dir",
        "batch_modulus": "batch_count", "batch_remainder": "batch_remainder",
        "batch_id": "batch_id", "resume_source_table": "source_table",
        "resume_chunk_id": "chunk_id",
        **{f"{domain}_person_chunk_size": f"{domain}_chunk_size"
           for domain in ("condition", "procedure", "measurement", "drug", "observation")},
    }
    for name in (*variable_fields, *POLICY_VARIABLES):
        # Attach paths and the batch modulus are not consulted as variables
        # outside preparation. Ignore unrelated legacy-wrapper arguments.
        used = name in policy_variables
        if name in variable_fields:
            used = variable_fields[name] in fields and name not in ("partition_db", "src_db")
            if name == "batch_modulus":
                used = settings.phase == "prep"
        replacement = ""
        if used:
            if name in POLICY_VARIABLES:
                value = str(policies[POLICY_VARIABLES[name]]).lower()
            else:
                value = getattr(settings, variable_fields[name])
                value = "'" + sql_quote(value) + "'" if isinstance(value, str) else str(value)
            replacement = f"SET VARIABLE {name} = {value};"
        text = replace_regex_once(
            text, rf"^SET\s+VARIABLE\s+{re.escape(name)}\s*=.*;$",
            replacement, name,
        )

    text = replace_known_literals(text, {
        token: sql_quote(getattr(settings, field))
        for token, field in (("__SRC_DB__", "source_db"), ("__PARTITION_DB__", "partition_db"))
        if token in text
    })
    return ensure_no_placeholders(text)
