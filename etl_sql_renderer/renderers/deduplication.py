"""Render phase- and domain-specific deduplication SQL."""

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


MARKERS = {
    "common_end": "-- >>> COMMON END",
    "duplicate_counts_start": "-- >>> DUPLICATE COUNTS START",
    "consolidate_start": "-- >>> CONSOLIDATE START",
    "prep_start": "-- >>> PREP START",
    "map_start": "-- >>> MAP START",
    "domain_start": "-- >>> DOMAIN START",
    "merge_start": "-- >>> MERGE START",
    "finalize_start": "-- >>> FINALIZE START",
}

DOMAINS = {
    "lab_result": {
        "parquet": "lab_result.parquet",
        "map": "lab_result_rewrite_map",
        "dedup": "lab_result_dedup",
        "date_col": "date",
    },
    "medication_drug": {
        "parquet": "medication_drug.parquet",
        "map": "medication_drug_rewrite_map",
        "dedup": "medication_drug_dedup",
        "date_col": "start_date",
    },
    "medication_ingredient": {
        "parquet": "medication_ingredient.parquet",
        "map": "medication_ingredient_rewrite_map",
        "dedup": "medication_ingredient_dedup",
        "date_col": "start_date",
    },
    "vitals": {
        "parquet": "vitals_signs.parquet",
        "map": "vitals_rewrite_map",
        "dedup": "vitals_dedup",
        "date_col": "date",
    },
    "diagnosis": {
        "parquet": "diagnosis.parquet",
        "map": "diagnosis_rewrite_map",
        "dedup": "diagnosis_dedup",
        "date_col": "date",
    },
    "procedure": {
        "parquet": "procedure.parquet",
        "map": "procedure_rewrite_map",
        "dedup": "procedure_dedup",
        "date_col": "date",
    },
}

DUPLICATE_COUNT_DEFINITIONS = {
    "lab": (
        "type_2_lab_counts",
        "['duplicate_group_id', 'patient_id', 'encounter_id', 'start_date', "
        "'total_count', 'date_matched_row_count', 'lab_result_has_rows']",
    ),
    "procedure": (
        "type_2_procedure_counts",
        "['duplicate_group_id', 'patient_id', 'encounter_id', 'start_date', "
        "'total_count', 'date_matched_row_count', 'procedure_has_rows']",
    ),
    "diagnosis": (
        "type_2_diagnosis_counts",
        "['duplicate_group_id', 'patient_id', 'encounter_id', 'start_date', "
        "'total_count', 'date_matched_row_count', 'diagnosis_has_rows']",
    ),
    "vitals": (
        "type_2_vitals_counts",
        "['duplicate_group_id', 'patient_id', 'encounter_id', 'start_date', "
        "'total_count', 'date_matched_row_count', 'vitals_has_rows']",
    ),
    "medication": (
        "type_2_medication_counts",
        "['duplicate_group_id', 'patient_id', 'encounter_id', 'start_date', "
        "'total_count', 'date_matched_row_count', 'medication_drug_has_rows', "
        "'medication_ingredient_has_rows']",
    ),
}

PHASES = (
    "duplicate_counts",
    "consolidate",
    "prep",
    "map",
    "domain",
    "merge",
    "finalize",
)


@dataclass(frozen=True)
class Settings:
    phase: str
    threads: int
    memory_limit: str
    temp_dir: str
    max_temp_size: str
    tnx_dir: str
    duplicate_check_db: str
    stage_db: str
    domain: str
    domain_db: str
    duplicate_count_domain: str
    lab_count_db: str
    procedure_count_db: str
    diagnosis_count_db: str
    vitals_count_db: str
    medication_count_db: str


def _select_phase(text: str, phase: str) -> str:
    positions = marker_positions(text, MARKERS)
    common = text[
        : positions["common_end"] + len(MARKERS["common_end"])
    ]
    phases = {
        "duplicate_counts": text[
            positions["duplicate_counts_start"] : positions["consolidate_start"]
        ],
        "consolidate": text[
            positions["consolidate_start"] : positions["prep_start"]
        ],
        "prep": text[positions["prep_start"] : positions["map_start"]],
        "map": text[positions["map_start"] : positions["domain_start"]],
        "domain": text[
            positions["domain_start"] : positions["merge_start"]
        ],
        "merge": text[
            positions["merge_start"] : positions["finalize_start"]
        ],
        "finalize": text[positions["finalize_start"] :],
    }
    if phase not in phases:
        raise RendererError(f"Unsupported deduplication phase: {phase}")
    return common + "\n\n" + phases[phase]


def render_sql(template: str, settings: Settings) -> str:
    if settings.domain not in DOMAINS:
        raise RendererError(
            f"Unsupported deduplication domain: {settings.domain}"
        )
    if settings.duplicate_count_domain not in DUPLICATE_COUNT_DEFINITIONS:
        raise RendererError(
            "Unsupported duplicate-count domain: "
            f"{settings.duplicate_count_domain}"
        )

    text = _select_phase(template, settings.phase)
    domain = DOMAINS[settings.domain]
    duplicate_table, duplicate_columns = DUPLICATE_COUNT_DEFINITIONS[
        settings.duplicate_count_domain
    ]

    text = replace_runtime_settings(
        text,
        threads=settings.threads,
        memory_limit=settings.memory_limit,
        temp_dir=settings.temp_dir,
        max_temp_size=settings.max_temp_size,
    )
    text = replace_regex_once(
        text,
        r"^SET\s+VARIABLE\s+tnx_dir\s*=.*;$",
        f"SET VARIABLE tnx_dir = '{sql_quote(settings.tnx_dir)}';",
        "SET VARIABLE tnx_dir",
    )
    text = replace_known_literals(
        text,
        {
            "__DUPCHECK_DB__": sql_quote(settings.duplicate_check_db),
            "__STAGE_DB__": sql_quote(settings.stage_db),
            "__DOMAIN_DB__": sql_quote(settings.domain_db),
            "__DOMAIN_NAME__": settings.domain,
            "__DOMAIN_PARQUET__": domain["parquet"],
            "__DOMAIN_MAP__": domain["map"],
            "__DOMAIN_DEDUP__": domain["dedup"],
            "__DOMAIN_DATE_COL__": domain["date_col"],
            "__DUPLICATE_COUNT_NAME__": settings.duplicate_count_domain,
            "__DUPLICATE_COUNT_TABLE__": duplicate_table,
            "__DUPLICATE_COUNT_COLUMNS__": duplicate_columns,
            "__LAB_DUPLICATE_COUNT_DB__": sql_quote(settings.lab_count_db),
            "__PROCEDURE_DUPLICATE_COUNT_DB__": sql_quote(
                settings.procedure_count_db
            ),
            "__DIAGNOSIS_DUPLICATE_COUNT_DB__": sql_quote(
                settings.diagnosis_count_db
            ),
            "__VITALS_DUPLICATE_COUNT_DB__": sql_quote(
                settings.vitals_count_db
            ),
            "__MEDICATION_DUPLICATE_COUNT_DB__": sql_quote(
                settings.medication_count_db
            ),
        },
    )
    return ensure_no_placeholders(text)
