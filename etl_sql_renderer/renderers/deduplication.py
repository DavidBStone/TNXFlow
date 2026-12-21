"""Render phase- and domain-specific deduplication SQL."""

from dataclasses import dataclass, replace

from etl_config_resolver.deduplication.policy import VISIT_TYPES

from ..common import (
    RendererError,
    ensure_no_placeholders,
    marker_positions,
    replace_known_literals,
    replace_literal_checked,
    replace_regex_once,
    replace_runtime_settings,
    require_settings,
    sql_quote,
    validate_runtime_settings,
)


MARKERS = {
    "common_end": "-- >>> COMMON END",
    "duplicate_counts_start": "-- >>> DUPLICATE COUNTS START",
    "type3_map_start": "-- >>> TYPE3 MAP START",
    "consolidate_start": "-- >>> CONSOLIDATE START",
    "prep_start": "-- >>> PREP START",
    "map_start": "-- >>> MAP START",
    "domain_start": "-- >>> DOMAIN START",
    "merge_start": "-- >>> MERGE START",
    "finalize_start": "-- >>> FINALIZE START",
}

SECTION_MARKERS = {
    name: f"-- >>> {name.replace('_', ' ').upper()}"
    for name in (
        "type1_resolve_start", "type1_resolve_end", "type2_resolve_start",
        "type2_reassign_start", "type2_reassign_end",
        "domain_reassign_start", "domain_reassign_end",
        "domain_extrema_start", "domain_extrema_end",
        "finalize_step3_start", "finalize_step3_end",
        "finalize_dateonly_cleanup_start", "finalize_dateonly_cleanup_end",
        "finalize_step4_start", "finalize_step4_end",
    )
}


def _replace_section(text: str, start: str, end: str, replacement: str) -> str:
    positions = marker_positions(
        text, {start: SECTION_MARKERS[start], end: SECTION_MARKERS[end]}
    )
    if positions[start] >= positions[end]:
        raise RendererError(f"Section markers out of order: {start}, {end}")
    return text[:positions[start]] + replacement + text[positions[end]:]


def _replace_tail(text: str, start: str, replacement: str) -> str:
    position = marker_positions(text, {start: SECTION_MARKERS[start]})[start]
    return text[:position] + replacement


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
        "'total_count', 'date_matched_row_count', 'lab_result_has_rows', "
        "'raw_reference_count', 'raw_date_matched_count']",
    ),
    "procedure": (
        "type_2_procedure_counts",
        "['duplicate_group_id', 'patient_id', 'encounter_id', 'start_date', "
        "'total_count', 'date_matched_row_count', 'procedure_has_rows', "
        "'raw_reference_count', 'raw_date_matched_count']",
    ),
    "diagnosis": (
        "type_2_diagnosis_counts",
        "['duplicate_group_id', 'patient_id', 'encounter_id', 'start_date', "
        "'total_count', 'date_matched_row_count', 'diagnosis_has_rows', "
        "'raw_reference_count', 'raw_date_matched_count']",
    ),
    "vitals": (
        "type_2_vitals_counts",
        "['duplicate_group_id', 'patient_id', 'encounter_id', 'start_date', "
        "'total_count', 'date_matched_row_count', 'vitals_has_rows', "
        "'raw_reference_count', 'raw_date_matched_count']",
    ),
    "medication": (
        "type_2_medication_counts",
        "['duplicate_group_id', 'patient_id', 'encounter_id', 'start_date', "
        "'total_count', 'date_matched_row_count', 'medication_drug_has_rows', "
        "'medication_ingredient_has_rows', 'raw_reference_count', "
        "'raw_date_matched_count']",
    ),
}


def _shared_count_sql(name: str, count_type_2: bool) -> str:
    """One clinical-source pass per domain for Type 2 and Type 3 candidates."""
    sources = {
        "lab": ("lab_result", "date", "lab_result_has_rows"),
        "procedure": ("procedure", "date", "procedure_has_rows"),
        "diagnosis": ("diagnosis", "date", "diagnosis_has_rows"),
        "vitals": ("vitals_signs", "date", "vitals_has_rows"),
        "medication": ("", "start_date", ""),
    }
    source, date_col, presence = sources[name]
    table = DUPLICATE_COUNT_DEFINITIONS[name][0]
    columns = DUPLICATE_COUNT_DEFINITIONS[name][1]
    keys = "SELECT DISTINCT patient_id, encounter_id FROM dupsrc.dupcheck.type_3_unique_encounters"
    if count_type_2:
        keys += "\nUNION\nSELECT DISTINCT patient_id, encounter_id FROM dupsrc.dupcheck.type_2_unique_duplicate_encounters"
    header = f"""
ATTACH '__DUPCHECK_DB__' AS dupsrc (READ_ONLY);
CREATE SCHEMA IF NOT EXISTS duplicate_counts;
CREATE TEMP TABLE candidate_keys AS {keys};
"""
    if name != "medication":
        events = f"""
CREATE TEMP TABLE candidate_events AS
SELECT d.patient_id, d.encounter_id, d.{date_col} AS event_date,
       COUNT(*)::BIGINT AS raw_count
FROM read_parquet(getvariable('tnx_dir') || '/{source}.parquet') AS d
JOIN candidate_keys AS k ON d.patient_id = k.patient_id
                        AND d.encounter_id = k.encounter_id
GROUP BY d.patient_id, d.encounter_id, d.{date_col};
"""
        count_sql = f"""
CREATE TABLE duplicate_counts.{table} AS
SELECT t.duplicate_group_id, t.patient_id, t.encounter_id, t.start_date,
       SUM(e.raw_count)::BIGINT AS total_count,
       COALESCE(SUM(e.raw_count) FILTER (WHERE e.event_date = t.start_date), 0)::BIGINT
           AS date_matched_row_count,
       true AS {presence}
FROM dupsrc.dupcheck.type_2_unique_duplicate_encounters AS t
JOIN candidate_events AS e ON t.patient_id = e.patient_id
                          AND t.encounter_id = e.encounter_id
GROUP BY t.duplicate_group_id, t.patient_id, t.encounter_id, t.start_date;
"""
    else:
        events = """
CREATE TEMP TABLE candidate_events AS
SELECT d.patient_id, d.encounter_id, d.start_date AS event_date,
       d.unique_id, 'drug'::VARCHAR AS source_name, COUNT(*)::BIGINT AS raw_count
FROM read_parquet(getvariable('tnx_dir') || '/medication_drug.parquet') AS d
JOIN candidate_keys AS k ON d.patient_id = k.patient_id
                        AND d.encounter_id = k.encounter_id
GROUP BY d.patient_id, d.encounter_id, d.start_date, d.unique_id
UNION ALL
SELECT d.patient_id, d.encounter_id, d.start_date AS event_date,
       d.unique_id, 'ingredient'::VARCHAR AS source_name, COUNT(*)::BIGINT AS raw_count
FROM read_parquet(getvariable('tnx_dir') || '/medication_ingredient.parquet') AS d
JOIN candidate_keys AS k ON d.patient_id = k.patient_id
                        AND d.encounter_id = k.encounter_id
GROUP BY d.patient_id, d.encounter_id, d.start_date, d.unique_id;
"""
        count_sql = f"""
CREATE TEMP TABLE unique_medication_events AS
SELECT DISTINCT patient_id, encounter_id, event_date, unique_id
FROM candidate_events WHERE unique_id IS NOT NULL;
CREATE TABLE duplicate_counts.{table} AS
WITH raw AS (
    SELECT t.duplicate_group_id, t.patient_id, t.encounter_id, t.start_date,
           SUM(e.raw_count)::BIGINT AS raw_reference_count,
           COALESCE(SUM(e.raw_count) FILTER (WHERE e.event_date = t.start_date), 0)::BIGINT
             AS raw_date_matched_count,
           COALESCE(SUM(e.raw_count) FILTER (WHERE e.unique_id IS NULL), 0)::BIGINT
             AS null_score,
           COALESCE(SUM(e.raw_count) FILTER (WHERE e.unique_id IS NULL
                         AND e.event_date = t.start_date), 0)::BIGINT AS null_date_score,
           BOOL_OR(e.source_name = 'drug') AS medication_drug_has_rows,
           BOOL_OR(e.source_name = 'ingredient') AS medication_ingredient_has_rows
    FROM dupsrc.dupcheck.type_2_unique_duplicate_encounters AS t
    JOIN candidate_events AS e ON t.patient_id = e.patient_id
                              AND t.encounter_id = e.encounter_id
    GROUP BY t.duplicate_group_id, t.patient_id, t.encounter_id, t.start_date
), nonnull AS (
    SELECT t.duplicate_group_id, t.patient_id, t.encounter_id, t.start_date,
           COUNT(*)::BIGINT AS unique_score,
           COUNT(*) FILTER (WHERE e.event_date = t.start_date)::BIGINT AS unique_date_score
    FROM dupsrc.dupcheck.type_2_unique_duplicate_encounters AS t
    JOIN unique_medication_events AS e ON t.patient_id = e.patient_id
                                     AND t.encounter_id = e.encounter_id
    GROUP BY t.duplicate_group_id, t.patient_id, t.encounter_id, t.start_date
)
SELECT r.duplicate_group_id, r.patient_id, r.encounter_id, r.start_date,
       (r.null_score + COALESCE(n.unique_score, 0))::BIGINT AS total_count,
       (r.null_date_score + COALESCE(n.unique_date_score, 0))::BIGINT
           AS date_matched_row_count,
       r.medication_drug_has_rows, r.medication_ingredient_has_rows,
       r.raw_reference_count, r.raw_date_matched_count
FROM raw AS r
LEFT JOIN nonnull AS n USING (duplicate_group_id, patient_id, encounter_id, start_date);
"""
    if name != "medication":
        count_sql = count_sql.replace(
            f"true AS {presence}",
            f"true AS {presence}, SUM(e.raw_count)::BIGINT AS raw_reference_count, "
            "COALESCE(SUM(e.raw_count) FILTER (WHERE e.event_date = t.start_date), 0)::BIGINT "
            "AS raw_date_matched_count",
        )
    if not count_type_2:
        # Preserve the table shape for the existing worker contract without
        # evaluating any Type 2 candidate rows.
        count_sql = f"""
CREATE TABLE duplicate_counts.{table} AS
SELECT NULL::BIGINT AS duplicate_group_id, NULL::VARCHAR AS patient_id,
       NULL::VARCHAR AS encounter_id, NULL::VARCHAR AS start_date,
       NULL::BIGINT AS total_count, NULL::BIGINT AS date_matched_row_count,
       {('NULL::BOOLEAN AS medication_drug_has_rows, NULL::BOOLEAN AS medication_ingredient_has_rows' if name == 'medication' else f'NULL::BOOLEAN AS {presence}')},
       NULL::BIGINT AS raw_reference_count, NULL::BIGINT AS raw_date_matched_count
WHERE false;
"""
    return header + events + count_sql + f"""
CREATE TABLE duplicate_counts.type_3_{name}_counts AS
SELECT p.patient_id, p.encounter_id,
       COALESCE(SUM(e.raw_count), 0)::BIGINT AS raw_reference_count
FROM dupsrc.dupcheck.type_3_unique_encounters AS p
LEFT JOIN candidate_events AS e ON p.patient_id = e.patient_id
                                AND p.encounter_id = e.encounter_id
GROUP BY p.patient_id, p.encounter_id;
SELECT CASE WHEN (
    SELECT list(column_name ORDER BY column_index)
    FROM duckdb_columns()
    WHERE database_name = current_database()
      AND schema_name = 'duplicate_counts'
      AND table_name = '{table}'
) = {columns}
THEN 'Duplicate-count columns validated'
ELSE error('Duplicate-count column validation failed: {name}') END;
SELECT CASE WHEN (SELECT COUNT(*) FROM duplicate_counts.{table}) = (
    SELECT COUNT(*) FROM (
        SELECT duplicate_group_id, patient_id, encounter_id, start_date
        FROM duplicate_counts.{table} GROUP BY ALL
    )
)
THEN 'Duplicate-count grain validated'
ELSE error('Duplicate-count grain validation failed: {name}') END;
CHECKPOINT;
"""

PHASE_ALIASES = {"count_domain": "duplicate_counts", "type2_map": "map"}
MERGE_ORDER = ("procedure", "medication_drug", "diagnosis", "vitals",
               "lab_result", "medication_ingredient")

PHASES = (
    "duplicate_counts",
    "type3_map",
    "consolidate",
    "prep",
    "map",
    "domain",
    "merge",
    "finalize",
    *PHASE_ALIASES,
)


@dataclass(frozen=True)
class Settings:
    phase: str
    threads: int
    memory_limit: str
    temp_dir: str
    max_temp_size: str
    tnx_dir: str = ""
    duplicate_check_db: str = ""
    stage_db: str = ""
    domain: str = ""
    domain_db: str = ""
    duplicate_count_domain: str = ""
    lab_count_db: str = ""
    procedure_count_db: str = ""
    diagnosis_count_db: str = ""
    vitals_count_db: str = ""
    medication_count_db: str = ""
    execution_plan: dict | None = None
    domain_databases: dict[str, str] | None = None


def _select_phase(text: str, phase: str) -> str:
    positions = marker_positions(text, MARKERS)
    if list(positions.values()) != sorted(positions.values()):
        raise RendererError("Deduplication phase markers are out of order")
    common = text[
        : positions["common_end"] + len(MARKERS["common_end"])
    ]
    phases = {
        "duplicate_counts": text[
            positions["duplicate_counts_start"] : positions["type3_map_start"]
        ],
        "type3_map": text[
            positions["type3_map_start"] : positions["consolidate_start"]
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


def _common(template: str) -> str:
    marker = MARKERS["common_end"]
    return template[:template.index(marker) + len(marker)] + "\n"


def _empty_consolidate() -> str:
    return """
CREATE SCHEMA IF NOT EXISTS mapstage;
CREATE TABLE IF NOT EXISTS mapstage.type_3_reassignment_map AS
SELECT NULL::VARCHAR AS patient_id, NULL::VARCHAR AS original_encounter_id,
       NULL::VARCHAR AS new_encounter_id WHERE false;
CREATE TABLE mapstage.duplicate_encounter_date_totals AS
SELECT NULL::BIGINT AS duplicate_group_id, NULL::VARCHAR AS patient_id,
       NULL::VARCHAR AS encounter_id, NULL::VARCHAR AS start_date,
       0::BIGINT AS total_count, 0::BIGINT AS date_matched_row_count,
       0::BIGINT AS raw_reference_count, 0::BIGINT AS raw_date_matched_count,
       false AS lab_result_has_rows, false AS vitals_has_rows,
       false AS diagnosis_has_rows, false AS procedure_has_rows,
       false AS medication_drug_has_rows, false AS medication_ingredient_has_rows
WHERE false;
CHECKPOINT;
"""


def _bypass_sql(phase: str) -> str:
    if phase == "prep":
        return """
DROP SCHEMA IF EXISTS dedup CASCADE;
CREATE SCHEMA dedup;
CREATE TABLE dedup.deduplication_validation_metrics (
    step VARCHAR, metric VARCHAR, metric_value BIGINT);
INSERT INTO dedup.deduplication_validation_metrics VALUES
    ('final', 'total_encounter_rows_removed', 0),
    ('final', 'total_encounter_rows_changed', 0);
CREATE TABLE dedup.encounter_dedup AS
SELECT ROW_NUMBER() OVER () AS encounter_tmp_row_id, e.*
FROM read_parquet(getvariable('tnx_dir') || '/encounter.parquet') AS e;
CREATE TABLE dedup.domain_redate_extrema AS
SELECT NULL::BIGINT AS encounter_tmp_row_id, NULL::VARCHAR AS patient_id,
       NULL::VARCHAR AS encounter_id, NULL::VARCHAR AS original_start_date,
       NULL::VARCHAR AS domain_name, NULL::VARCHAR AS min_event_date,
       NULL::VARCHAR AS max_event_date WHERE false;
CHECKPOINT;
"""
    if phase == "domain":
        return """
CREATE SCHEMA IF NOT EXISTS domainswap;
CREATE TABLE domainswap.__DOMAIN_DEDUP__ AS
SELECT * FROM read_parquet(getvariable('tnx_dir') || '/__DOMAIN_PARQUET__');
CREATE TABLE domainswap.domain_redate_extrema AS
SELECT NULL::BIGINT AS encounter_tmp_row_id, NULL::VARCHAR AS patient_id,
       NULL::VARCHAR AS encounter_id, NULL::VARCHAR AS original_start_date,
       NULL::VARCHAR AS domain_name, NULL::VARCHAR AS min_event_date,
       NULL::VARCHAR AS max_event_date WHERE false;
CHECKPOINT;
"""
    if phase == "finalize":
        return "CHECKPOINT;\n"
    raise RendererError(f"Unsupported bypass phase: {phase}")


def _empty_redate_extrema() -> str:
    return """CREATE TABLE domainswap.domain_redate_extrema AS
SELECT NULL::BIGINT AS encounter_tmp_row_id, NULL::VARCHAR AS patient_id,
       NULL::VARCHAR AS encounter_id, NULL::VARCHAR AS original_start_date,
       NULL::VARCHAR AS domain_name, NULL::VARCHAR AS min_event_date,
       NULL::VARCHAR AS max_event_date WHERE false;
\n"""


def render_sql(template: str, settings: Settings) -> str:
    settings = replace(settings, phase=PHASE_ALIASES.get(settings.phase, settings.phase))
    validate_runtime_settings(settings)
    if settings.domain_databases is not None:
        if settings.phase != "merge":
            raise RendererError("domain_databases is only supported by the merge phase")
        if (not isinstance(settings.domain_databases, dict)
                or set(settings.domain_databases) != set(MERGE_ORDER)
                or any(not isinstance(path, str) or not path.strip()
                       for path in settings.domain_databases.values())):
            raise RendererError("merge requires a database path for every domain: "
                                + ", ".join(MERGE_ORDER))
        return "\n".join(
            render_sql(template, replace(settings, domain=domain,
                       domain_db=settings.domain_databases[domain], domain_databases=None))
            + "\nDETACH domainsrc;\n"
            for domain in MERGE_ORDER
        )
    if settings.phase in ("domain", "merge") and settings.domain not in DOMAINS:
        raise RendererError(
            f"Unsupported deduplication domain: {settings.domain}"
        )
    if (settings.phase == "duplicate_counts"
            and settings.duplicate_count_domain not in DUPLICATE_COUNT_DEFINITIONS):
        raise RendererError(
            "Unsupported duplicate-count domain: "
            f"{settings.duplicate_count_domain}"
        )

    if settings.execution_plan is not None and not isinstance(settings.execution_plan, dict):
        raise RendererError("execution_plan must be a JSON object")
    plan = settings.execution_plan or {}
    for name in ("bypass", "type_1_resolve", "type_2_counts", "type_3_counts",
                 "type_3_reassign", "type_2_reassign", "type_2_redate",
                 "remove_unlinked", "collect_redate_extrema"):
        if name in plan and type(plan[name]) is not bool:
            raise RendererError(f"execution_plan.{name} must be boolean")
    eligibility = plan.get("encounter_eligibility", {})
    if not isinstance(eligibility, dict) or any(type(value) is not bool for value in eligibility.values()):
        raise RendererError("execution_plan.encounter_eligibility must contain booleans")
    if plan.get("type_1_resolve", True) and "type_1_priority" in plan:
        priority = plan["type_1_priority"]
        if (not isinstance(priority, list) or len(priority) != len(VISIT_TYPES)
                or any(not isinstance(value, str) for value in priority)
                or set(priority) != set(VISIT_TYPES)):
            raise RendererError("execution_plan.type_1_priority must contain every supported visit type once")
    text = _select_phase(template, settings.phase)
    if plan.get("bypass") and settings.phase in ("prep", "domain", "finalize"):
        text = _common(template) + _bypass_sql(settings.phase)
    elif settings.phase == "consolidate" and not plan.get("type_2_counts", True):
        text = _common(template) + _empty_consolidate()
    if settings.phase == "consolidate" and plan.get("type_2_counts", True):
        if plan.get("type_3_reassign"):
            text = text.replace("__T3_TOTAL_ID__", "COALESCE(t3.new_encounter_id, t2.encounter_id)")
            text = text.replace(
                "__T3_TOTAL_JOIN__",
                "LEFT JOIN mapstage.type_3_reassignment_map AS t3 "
                "ON t2.patient_id = t3.patient_id "
                "AND t2.encounter_id = t3.original_encounter_id",
            )
        else:
            text = text.replace("__T3_TOTAL_ID__", "t2.encounter_id")
            text = text.replace("__T3_TOTAL_JOIN__", "")
    if settings.phase == "duplicate_counts" and plan.get("type_3_counts", False):
        common = text[:text.index(MARKERS["common_end"]) + len(MARKERS["common_end"])]
        text = common + "\n" + _shared_count_sql(
            settings.duplicate_count_domain, plan.get("type_2_counts", True)
        )
    if settings.phase == "prep" and not plan.get("bypass"):
        if plan.get("type_3_reassign"):
            text = text.replace(
                "__ENCOUNTER_SOURCE_COLUMNS__",
                "e.* REPLACE (COALESCE(t3.new_encounter_id, e.encounter_id) AS encounter_id)",
            ).replace(
                "__ENCOUNTER_TYPE3_JOIN__",
                "LEFT JOIN stagedb.mapstage.type_3_reassignment_map AS t3 "
                "ON e.patient_id = t3.patient_id AND e.encounter_id = t3.original_encounter_id",
            ).replace(
                "__TYPE1_GROUP_JOIN__",
                "LEFT JOIN stagedb.mapstage.type_3_reassignment_map AS t3 "
                "ON e.patient_id = t3.patient_id "
                "AND e.encounter_id = t3.new_encounter_id",
            ).replace("__TYPE1_GROUP_ID__", "COALESCE(t3.original_encounter_id, e.encounter_id)")
        else:
            text = text.replace("__ENCOUNTER_SOURCE_COLUMNS__", "e.*")
            text = text.replace("__ENCOUNTER_TYPE3_JOIN__", "")
            text = text.replace("__TYPE1_GROUP_JOIN__", "")
            text = text.replace("__TYPE1_GROUP_ID__", "e.encounter_id")
        if not plan.get("type_1_resolve", True):
            text = _replace_section(
                text, "type1_resolve_start", "type1_resolve_end",
                "INSERT INTO dedup.deduplication_validation_metrics VALUES "
                "('step_1', 'step_1_encounter_rows_removed', 0);\n"
                "CHECKPOINT;\n\n",
            )
        priority = plan.get("type_1_priority") or (
            "IMP", "NONAC", "SS", "OBSENC", "EMER", "AMB", "HH", "VR", "PRENC"
        )
        new_ranking = "CASE type\n" + "\n".join(
            f"            WHEN '{value}' THEN {index}"
            for index, value in enumerate(priority, 1)
        ) + "\n            ELSE 999\n        END"
        if plan.get("type_1_resolve", True):
            text = replace_literal_checked(
                text, "__TYPE1_PRIORITY_CASE__", new_ranking,
                "Type 1 priority", expected_count=1,
            )
        eligibility = plan.get("encounter_eligibility", {})
        text = text.replace("__RULE07__", str(bool(eligibility.get("include_trinetx_derived_clinical_events", True))).lower())
        text = text.replace("__RULE08__", str(bool(eligibility.get("include_nlp_clinical_events", True))).lower())
        text = text.replace("__TYPE1_RESOLVE__", str(bool(plan.get("type_1_resolve", True))).lower())
        text = text.replace("__REMOVE_UNLINKED__", str(bool(plan.get("remove_unlinked", True))).lower())
        if not plan.get("type_2_counts", True):
            text = _replace_tail(text, "type2_resolve_start", """
ALTER TABLE dedup.encounter_tmp RENAME TO encounter_dedup;
CREATE TABLE dedup.domain_redate_extrema AS
SELECT NULL::BIGINT AS encounter_tmp_row_id, NULL::VARCHAR AS patient_id,
       NULL::VARCHAR AS encounter_id, NULL::VARCHAR AS original_start_date,
       NULL::VARCHAR AS domain_name, NULL::VARCHAR AS min_event_date,
       NULL::VARCHAR AS max_event_date WHERE false;
CREATE TABLE dedup.duplicate_encounter_classification AS
SELECT NULL::VARCHAR AS patient_id, NULL::VARCHAR AS encounter_id,
       NULL::BIGINT AS linked_row_count, NULL::BIGINT AS raw_reference_count,
       NULL::BIGINT AS date_matched_row_count,
       NULL::BIGINT AS surviving_start_date_count,
       NULL::VARCHAR AS duplicate_bucket WHERE false;
INSERT INTO dedup.deduplication_validation_metrics VALUES
    ('step_2', 'step_2_encounter_rows_removed', 0),
    ('step_3', 'step_3_encounter_rows_removed', 0),
    ('step_4', 'step_4_encounter_rows_redated', 0);
INSERT INTO dedup.deduplication_validation_metrics
SELECT 'final', 'total_encounter_rows_removed',
       COALESCE(SUM(metric_value), 0)::BIGINT
FROM dedup.deduplication_validation_metrics
WHERE metric LIKE '%encounter_rows_removed';
INSERT INTO dedup.deduplication_validation_metrics VALUES
    ('final', 'total_encounter_rows_changed', 0);
CHECKPOINT;
""")
    if settings.phase == "map":
        text = text.replace("__TYPE2_REASSIGN__", str(bool(plan.get("type_2_reassign", True))).lower())
        text = text.replace("__TYPE2_REDATE__", str(bool(plan.get("type_2_redate", True))).lower())
        if not plan.get("type_2_reassign", True):
            replacement = """
ALTER TABLE dedup.encounter_tmp RENAME TO encounter_swap;
CREATE VIEW dedup.encounter_tmp AS SELECT * FROM dedup.encounter_swap;
\n"""
            text = _replace_section(
                text, "type2_reassign_start", "type2_reassign_end", replacement
            )
    if settings.phase == "domain" and not plan.get("bypass"):
        source = "read_parquet(getvariable('tnx_dir') || '/__DOMAIN_PARQUET__')"
        if plan.get("type_3_reassign"):
            source = (
                "(SELECT e.* REPLACE (COALESCE(t3.new_encounter_id, e.encounter_id) "
                "AS encounter_id) FROM " + source + " AS e "
                "LEFT JOIN mapsrc.mapstage.type_3_reassignment_map AS t3 "
                "ON e.patient_id = t3.patient_id "
                "AND e.encounter_id = t3.original_encounter_id)"
            )
        if not plan.get("type_2_reassign", True):
            text = _replace_section(
                text, "domain_reassign_start", "domain_reassign_end",
                "CREATE TABLE domainswap.__DOMAIN_DEDUP__ AS\n"
                f"SELECT * FROM {source};\n\n",
            )
        else:
            text = text.replace("__DOMAIN_SOURCE__", source)
        if not plan.get("collect_redate_extrema", True):
            text = _replace_section(
                text, "domain_extrema_start", "domain_extrema_end",
                _empty_redate_extrema(),
            )
    if settings.phase == "finalize" and not plan.get("bypass"):
        text = text.replace("__REMOVE_UNLINKED__", str(bool(plan.get("remove_unlinked", True))).lower())
        if plan.get("type_2_counts", True) and not plan.get("type_2_reassign", True):
            replacement = """
INSERT INTO dedup.deduplication_validation_metrics VALUES
    ('step_3', 'step_3_encounter_rows_removed', 0);
\n"""
            text = _replace_section(
                text, "finalize_step3_start", "finalize_step3_end", replacement
            )
            text = text.replace("DROP TABLE dedup.encounter_tmp;", "DROP VIEW dedup.encounter_tmp;")
            text = text.replace(
                "DROP TABLE dedup.encounter_swap;\nDROP VIEW dedup.encounter_tmp;",
                "DROP VIEW dedup.encounter_tmp;\nDROP TABLE dedup.encounter_swap;",
            )
        elif plan.get("type_2_counts", True) and not plan.get("remove_unlinked", True):
            replacement = """
CREATE TABLE dedup.dateonly_cleanup_counts AS
SELECT 0::BIGINT AS dateonly_unlinked_encounter_row_removal_count;
\n"""
            text = _replace_section(
                text, "finalize_dateonly_cleanup_start",
                "finalize_dateonly_cleanup_end", replacement,
            )
        if plan.get("type_2_counts", True) and not plan.get("collect_redate_extrema", True):
            drop_working_view = (
                "DROP VIEW dedup.encounter_tmp;\n"
                if not plan.get("type_2_reassign", True)
                else "DROP TABLE dedup.encounter_tmp;\n"
            )
            replacement = "\n" + drop_working_view + """
ALTER TABLE dedup.encounter_swap RENAME TO encounter_dedup;
INSERT INTO dedup.deduplication_validation_metrics VALUES
    ('step_4', 'step_4_encounter_rows_redated', 0);
\n"""
            text = _replace_section(
                text, "finalize_step4_start", "finalize_step4_end", replacement
            )
    if settings.phase == "finalize" and not plan.get("bypass") and not plan.get("type_2_counts", True):
        text = _common(template) + "CHECKPOINT;\n"
    domain = DOMAINS.get(settings.domain, {})
    duplicate_table, duplicate_columns = DUPLICATE_COUNT_DEFINITIONS.get(
        settings.duplicate_count_domain, ("", "")
    )

    text = replace_runtime_settings(
        text,
        threads=settings.threads,
        memory_limit=settings.memory_limit,
        temp_dir=settings.temp_dir,
        max_temp_size=settings.max_temp_size,
    )
    # Stored duplicate-check views also read this session variable, even when
    # the selected SQL only names an attached view rather than parquet_scan.
    if "getvariable('tnx_dir')" in text or settings.phase in ("duplicate_counts", "type3_map"):
        require_settings(settings, ("tnx_dir",))
        if not isinstance(settings.tnx_dir, str):
            raise RendererError("tnx_dir must be a path string")
        text = replace_regex_once(
            text, r"^SET\s+VARIABLE\s+tnx_dir\s*=.*;$",
            f"SET VARIABLE tnx_dir = '{sql_quote(settings.tnx_dir)}';", "tnx_dir",
        )
    else:
        text = replace_regex_once(
            text, r"^SET\s+VARIABLE\s+tnx_dir\s*=.*;$", "", "tnx_dir",
        )
    path_fields = {
        "__DUPCHECK_DB__": "duplicate_check_db", "__STAGE_DB__": "stage_db",
        "__DOMAIN_DB__": "domain_db", "__LAB_DUPLICATE_COUNT_DB__": "lab_count_db",
        "__PROCEDURE_DUPLICATE_COUNT_DB__": "procedure_count_db",
        "__DIAGNOSIS_DUPLICATE_COUNT_DB__": "diagnosis_count_db",
        "__VITALS_DUPLICATE_COUNT_DB__": "vitals_count_db",
        "__MEDICATION_DUPLICATE_COUNT_DB__": "medication_count_db",
    }
    require_settings(settings, tuple(name for token, name in path_fields.items() if token in text))
    for token, name in path_fields.items():
        if token in text and not isinstance(getattr(settings, name), str):
            raise RendererError(f"{name} must be a path string")
    text = replace_known_literals(
        text,
        {
            **{token: sql_quote(getattr(settings, name)) for token, name in path_fields.items()
               if token in text},
            "__DOMAIN_NAME__": settings.domain,
            "__DOMAIN_PARQUET__": domain.get("parquet", ""),
            "__DOMAIN_MAP__": domain.get("map", ""),
            "__DOMAIN_DEDUP__": domain.get("dedup", ""),
            "__DOMAIN_DATE_COL__": domain.get("date_col", ""),
            "__DUPLICATE_COUNT_NAME__": settings.duplicate_count_domain,
            "__DUPLICATE_COUNT_TABLE__": duplicate_table,
            "__DUPLICATE_COUNT_COLUMNS__": duplicate_columns,
        },
    )
    return ensure_no_placeholders(text)
