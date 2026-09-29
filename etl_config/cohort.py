"""Validate optional cohort date selectors and resolve their defaults."""
import math

from .validation import ConfigurationError, check_keys


# Fixed CDM table/date/field mappings are shared with the final-build renderer.
# User input supplies values, never identifiers or SQL fragments.
TABLE_RULES = {
    "condition_occurrence": {
        "date_field": "condition_start_date",
        "fields": {
            "condition_concept_id": "concept_id",
            "condition_source_value": "text",
        },
    },
    "procedure_occurrence": {
        "date_field": "procedure_date",
        "fields": {
            "procedure_concept_id": "concept_id",
            "procedure_source_value": "text",
        },
    },
    "drug_exposure": {
        "date_field": "drug_exposure_start_date",
        "fields": {
            "drug_concept_id": "concept_id",
            "drug_source_value": "text",
        },
    },
    "measurement": {
        "date_field": "measurement_date",
        "fields": {
            "measurement_concept_id": "concept_id",
            "measurement_source_value": "text",
            "value_as_concept_id": "concept_id",
            "value_source_value": "text",
            "value_as_number": "number",
        },
    },
    "observation": {
        "date_field": "observation_date",
        "fields": {
            "observation_concept_id": "concept_id",
            "observation_source_value": "text",
            "value_as_concept_id": "concept_id",
            "value_as_string": "text",
            "value_as_number": "number",
        },
    },
}


def _validated_value(value, value_type, label):
    if value_type == "concept_id":
        if type(value) is not int or value <= 0:
            raise ConfigurationError(f"{label}: values must be positive integers")
        return value
    if value_type == "text":
        if not isinstance(value, str) or not value.strip():
            raise ConfigurationError(f"{label}: values must be nonempty strings")
        # Preserve source-value spelling exactly; only reject blank strings.
        return value
    if value_type == "number":
        if type(value) not in (int, float):
            raise ConfigurationError(f"{label}: values must be finite numbers")
        # A canonical float makes 1 and 1.0 the same numeric selector.
        try:
            normalized = float(value)
        except (OverflowError, ValueError) as exc:
            raise ConfigurationError(f"{label}: values must be finite numbers") from exc
        if not math.isfinite(normalized):
            raise ConfigurationError(f"{label}: values must be finite numbers")
        return 0.0 if normalized == 0.0 else normalized
    raise AssertionError(f"Unsupported internal cohort value type: {value_type}")


def resolve_cohort(settings):
    """Return canonical, JSON-safe cohort selectors; empty blocks use defaults."""
    label = "cohort.yaml"
    check_keys(settings, ("config_version", "blocks"), label)
    if type(settings["config_version"]) is not int or settings["config_version"] != 1:
        raise ConfigurationError(f"{label}: config_version must be 1")

    blocks = settings["blocks"]
    if not isinstance(blocks, list):
        raise ConfigurationError(f"{label}: blocks must be a list")

    merged = {}
    for index, block in enumerate(blocks, 1):
        block_label = f"{label}: blocks[{index}]"
        check_keys(
            block,
            ("cohort_number", "table", "field", "values"),
            block_label,
        )
        cohort_number = block["cohort_number"]
        if type(cohort_number) is not int or cohort_number < 1:
            raise ConfigurationError(
                f"{block_label}.cohort_number must be a positive integer"
            )

        table = block["table"]
        if not isinstance(table, str) or table not in TABLE_RULES:
            choices = ", ".join(TABLE_RULES)
            raise ConfigurationError(
                f"{block_label}.table must be one of: {choices}"
            )
        field = block["field"]
        fields = TABLE_RULES[table]["fields"]
        if not isinstance(field, str) or field not in fields:
            choices = ", ".join(fields)
            raise ConfigurationError(
                f"{block_label}.field must be one of {table}: {choices}"
            )

        values = block["values"]
        if not isinstance(values, list) or not values:
            raise ConfigurationError(f"{block_label}.values must be a nonempty list")
        value_type = fields[field]
        normalized_values = {
            _validated_value(value, value_type, f"{block_label}.values")
            for value in values
        }
        key = (cohort_number, table, field)
        merged.setdefault(key, set()).update(normalized_values)

    canonical_blocks = []
    for (cohort_number, table, field), values in sorted(merged.items()):
        canonical_blocks.append({
            "cohort_number": cohort_number,
            "table": table,
            "field": field,
            "values": sorted(values),
        })

    return {"config_version": 1, "blocks": canonical_blocks}
