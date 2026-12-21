"""Render SQL for one TriNetX CSV-to-Parquet formatting task."""

from __future__ import annotations

from dataclasses import dataclass

from ..common import (
    RendererError,
    ensure_no_placeholders,
    replace_literal_checked,
    replace_runtime_settings,
    sql_quote,
)


# Keep the order used by the existing formatter. Metadata files are not table
# inputs here; RAW_DEDUP carries them through unchanged for later packaging.
TABLES = (
    "patient",
    "oncology_treatment",
    "tumor",
    "vitals_signs",
    "tumor_properties",
    "chemo_lines",
    "genomic",
    "medication_drug",
    "medication_ingredient",
    "lab_result",
    "encounter",
    "diagnosis",
    "procedure",
)

ONCOLOGY_TABLES = frozenset(
    ("oncology_treatment", "tumor", "tumor_properties", "chemo_lines", "genomic")
)

# Source column order and VARCHAR typing are part of the formatted Parquet
# contract consumed by the following stages.
SCHEMAS = {
    "patient": (
        "patient_id", "sex", "race", "ethnicity", "marital_status",
        "year_of_birth", "reason_yob_missing", "month_year_death",
        "death_date_source_id", "patient_regional_location", "source_id",
    ),
    "oncology_treatment": (
        "patient_id", "diagnosis_date", "tumor_site_code_system",
        "tumor_site_code", "morphology_code_system", "morphology_code",
        "oncology_treatment_start_date", "oncology_treatment_code_system",
        "oncology_treatment_code", "derived_by_TriNetX", "source_id",
    ),
    "tumor": (
        "patient_id", "diagnosis_date", "observation_date",
        "tumor_site_code_system", "tumor_site_code", "morphology_code_system",
        "morphology_code", "stage_code_system", "stage_code", "tumor_size",
        "number_of_lymph_nodes", "metastatic", "derived_by_TriNetX", "source_id",
    ),
    "vitals_signs": (
        "patient_id", "encounter_id", "code_system", "code", "date", "value",
        "text_value", "units_of_measure", "derived_by_TriNetX", "source_id",
    ),
    "tumor_properties": (
        "patient_id", "diagnosis_date", "observation_date",
        "tumor_site_code_system", "tumor_site_code", "morphology_code_system",
        "morphology_code", "tumor_property_code_system", "tumor_property_code",
        "derived_by_TriNetX", "source_id",
    ),
    "chemo_lines": (
        "patient_id", "start_date", "line", "derived_by_TriNetX", "source_id",
    ),
    "genomic": (
        "patient_id", "code_system", "code", "test_date",
        "derived_by_TriNetX", "source_id",
    ),
    "medication_drug": (
        "patient_id", "encounter_id", "unique_id", "code_system", "code",
        "start_date", "route", "brand", "strength", "quantity_dispensed",
        "days_supply", "derived_by_TriNetX", "source_id",
    ),
    "medication_ingredient": (
        "patient_id", "encounter_id", "unique_id", "code_system", "code",
        "start_date", "route", "brand", "strength", "derived_by_TriNetX",
        "source_id",
    ),
    "lab_result": (
        "patient_id", "encounter_id", "code_system", "code", "date",
        "lab_result_num_val", "lab_result_text_val", "units_of_measure",
        "derived_by_TriNetX", "source_id",
    ),
    "encounter": (
        "encounter_id", "patient_id", "start_date", "end_date", "type",
        "start_date_derived_by_TriNetX", "end_date_derived_by_TriNetX",
        "derived_by_TriNetX", "source_id",
    ),
    "diagnosis": (
        "patient_id", "encounter_id", "code_system", "code",
        "principal_diagnosis_indicator", "admitting_diagnosis", "reason_for_visit",
        "date", "derived_by_TriNetX", "source_id",
    ),
    "procedure": (
        "patient_id", "encounter_id", "code_system", "code",
        "principal_procedure_indicator", "date", "derived_by_TriNetX", "source_id",
    ),
}

POLICY_IDS = {
    "rule_01": "reject_reversed_encounter_dates",
    "rule_02": "reject_persons_without_birth_year",
    "rule_05": "include_oncology_and_genomics",
}


@dataclass(frozen=True)
class Settings:
    table: str
    csv_path: str
    output_path: str
    cdm_policies: dict[str, bool]
    threads: int
    memory_limit: str
    temp_dir: str
    max_temp_size: str


def _policy(settings: Settings, policy_id: str) -> bool:
    value = settings.cdm_policies.get(policy_id)
    if type(value) is not bool:
        raise RendererError(f"{policy_id} policy must be boolean")
    return value


def _render_empty_table(table: str, output_path: str) -> str:
    columns = ",\n  ".join(
        f'NULL::VARCHAR AS "{column}"' for column in SCHEMAS[table]
    )
    return (
        "COPY (\n  SELECT " + columns + "\n  WHERE FALSE\n) TO '"
        + sql_quote(output_path)
        + "' (FORMAT PARQUET, COMPRESSION ZSTD);\n"
    )


def render_sql(template: str, settings: Settings) -> str:
    """Render one selected table, including policy-required empty outputs."""
    if settings.table not in SCHEMAS:
        raise RendererError(
            f"Unsupported formatting table {settings.table!r}; choose from "
            + ", ".join(TABLES)
        )
    if not settings.csv_path:
        raise RendererError("CSV input path must not be empty")
    if not settings.output_path:
        raise RendererError("Parquet output path must not be empty")
    if type(settings.threads) is not int or settings.threads < 1:
        raise RendererError("threads must be a positive integer")

    include_oncology = _policy(
        settings, POLICY_IDS["rule_05"]
    )
    if settings.table in ONCOLOGY_TABLES and not include_oncology:
        return _render_empty_table(settings.table, settings.output_path)

    rule_01 = _policy(settings, POLICY_IDS["rule_01"])
    rule_02 = _policy(settings, POLICY_IDS["rule_02"])
    text = replace_runtime_settings(
        template,
        threads=settings.threads,
        memory_limit=settings.memory_limit,
        temp_dir=settings.temp_dir,
        max_temp_size=settings.max_temp_size,
    )

    columns = SCHEMAS[settings.table]
    columns_schema = ",\n".join(
        f"        '{column}': 'VARCHAR'" for column in columns
    )
    select_list = ",\n".join(f'    src."{column}"' for column in columns)
    rule_01_filter = "TRUE"
    if settings.table == "encounter" and rule_01:
        rule_01_filter = (
            "src.start_date IS NULL OR src.end_date IS NULL "
            "OR src.start_date <= src.end_date"
        )
    rule_02_filter = "TRUE"
    if settings.table == "patient" and rule_02:
        rule_02_filter = "TRY_CAST(src.year_of_birth AS INTEGER) IS NOT NULL"

    replacements = {
        "__CSV__": sql_quote(settings.csv_path),
        "__OUT_TMP__": sql_quote(settings.output_path),
        "__COLUMNS_SCHEMA__": columns_schema,
        "__SELECT_LIST__": select_list,
        "__RULE_01_FILTER__": rule_01_filter,
        "__RULE_02_FILTER__": rule_02_filter,
    }
    for placeholder, value in replacements.items():
        text = replace_literal_checked(
            text,
            placeholder,
            value,
            placeholder,
            expected_count=2 if placeholder == "__OUT_TMP__" else 1,
        )
    return ensure_no_placeholders(text)
