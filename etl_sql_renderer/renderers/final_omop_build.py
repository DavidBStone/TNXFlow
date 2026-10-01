"""Render final OMOP packaging SQL."""

from dataclasses import dataclass

from etl_config_resolver.cohort import TABLE_RULES, resolve_cohort

from ..common import (
    RendererError,
    ensure_no_placeholders,
    marker_positions,
    replace_known_literals,
    replace_literal_checked,
    replace_regex_once,
    replace_runtime_settings,
    sql_quote,
)


COHORT_MARKERS = {
    "start": "-- >>> COHORT EVENT DATE QUERIES START",
    "end": "-- >>> COHORT EVENT DATE QUERIES END",
}


@dataclass(frozen=True)
class Settings:
    cdm_policies: dict[str, bool]
    cohort: dict[str, object]
    source_db: str
    raw_dir: str
    vocab_dir: str
    output_db: str
    run_id: str
    threads: int
    memory_limit: str
    temp_dir: str
    max_temp_size: str


def _sql_value(value: object, value_type: str) -> str:
    if value_type == "concept_id":
        return str(value)
    if value_type == "number":
        return repr(value)
    if value_type == "text":
        return "'" + sql_quote(value) + "'"
    raise RendererError(f"Unsupported cohort selector value type: {value_type}")


def _cohort_event_queries_sql(blocks: list[dict[str, object]]) -> str:
    """Generate only the table-specific queries for configured date selectors."""
    configured_by_table = {}
    for block in blocks:
        configured_by_table.setdefault(block["table"], []).append(block)

    date_queries = []
    for table in TABLE_RULES:
        table_blocks = configured_by_table.get(table)
        if not table_blocks:
            continue
        clauses = []
        for block in table_blocks:
            field = block["field"]
            value_type = TABLE_RULES[table]["fields"][field]
            values = ", ".join(
                _sql_value(value, value_type) for value in block["values"]
            )
            clauses.append(
                f"(m.cohort_definition_id = {block['cohort_number']} "
                f"AND d.{field} IN ({values}))"
            )
        date_field = TABLE_RULES[table]["date_field"]
        date_queries.append(
            "SELECT m.cohort_definition_id, m.subject_id, "
            f"MIN(d.{date_field}) AS cohort_date\n"
            "FROM tmp_cohort_membership AS m\n"
            f"JOIN cdm.{table} AS d ON d.person_id = m.subject_id\n"
            "WHERE " + "\n   OR ".join(clauses) + "\n"
            "GROUP BY m.cohort_definition_id, m.subject_id"
        )

    if date_queries:
        return "\nUNION ALL\n".join(date_queries)
    # An empty, typed result lets the fixed SQL use the same aggregation without
    # scanning any clinical tables when all cohorts use observation periods.
    return (
        "SELECT NULL::INTEGER AS cohort_definition_id, "
        "NULL::BIGINT AS subject_id, NULL::DATE AS cohort_date\nWHERE FALSE"
    )


def render_sql(template: str, settings: Settings) -> str:
    value = settings.cdm_policies.get("reject_invalid_observation_periods")
    if type(value) is not bool:
        raise ValueError("reject_invalid_observation_periods policy must be boolean")
    text = replace_runtime_settings(
        template,
        threads=settings.threads,
        memory_limit=settings.memory_limit,
        temp_dir=settings.temp_dir,
        max_temp_size=settings.max_temp_size,
    )
    text = replace_known_literals(
        text,
        {
            "__SRC_DB__": sql_quote(settings.source_db),
            "__RAW_DIR__": sql_quote(settings.raw_dir),
            "__VOCAB_DIR__": sql_quote(settings.vocab_dir),
            "__OUT_DB__": sql_quote(settings.output_db),
            "__RUN_ID__": sql_quote(settings.run_id),
        },
    )
    text = replace_regex_once(
        text,
        r"^SET\s+VARIABLE\s+rule_03_enabled\s*=.*;$",
        f"SET VARIABLE rule_03_enabled = {'true' if value else 'false'};",
        "rule_03_enabled",
    )
    cohort = resolve_cohort(settings.cohort)
    configured_numbers = sorted({block["cohort_number"] for block in cohort["blocks"]})
    configured_list = ", ".join(map(str, configured_numbers))
    replacements = {
        "__COHORT_REQUESTED_ROWS__": (
            ", ".join(f"({number})" for number in configured_numbers)
            if configured_numbers else "(NULL::INTEGER)"
        ),
        "__COHORT_DEFAULT_FILTER__": (
            f"m.cohort_definition_id NOT IN ({configured_list})"
            if configured_numbers else "TRUE"
        ),
    }
    for placeholder, replacement in replacements.items():
        text = replace_literal_checked(
            text, placeholder, replacement, placeholder, expected_count=1
        )
    positions = marker_positions(text, COHORT_MARKERS)
    start = positions["start"]
    end = positions["end"]
    if start >= end:
        raise RendererError("Cohort event-date SQL markers are out of order")
    text = (
        text[:start + len(COHORT_MARKERS["start"])]
        + "\n"
        + _cohort_event_queries_sql(cohort["blocks"])
        + "\n"
        + text[end:]
    )
    return ensure_no_placeholders(text)
