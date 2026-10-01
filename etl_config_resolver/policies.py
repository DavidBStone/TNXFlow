"""Validate the fixed CDM policy file and resolve its boolean controls."""

from .validation import ConfigurationError, check_keys


POLICY_IDS = (
    "reject_reversed_encounter_dates",
    "reject_persons_without_birth_year",
    "reject_invalid_observation_periods",
    "reject_unmapped_or_unsupported_events",
    "include_oncology_and_genomics",
    "reject_negative_days_supply_records",
    "include_trinetx_derived_clinical_events",
    "include_nlp_clinical_events",
    "include_ingredient_only_medications",
    "reject_numeric_measurements_without_units",
    "reject_unmapped_categorical_results",
    "include_resultless_measurements",
)

STAGE_RULES = {
    "FORMAT_TRINETX": (1, 2, 5),
    "DEDUPLICATION": (7, 8),
    "BUILD_CDM": (4, 6, 7, 8, 9, 10, 11, 12),
    "FINAL_OMOP_BUILD": (3,),
}


def resolve_policies(settings):
    label = "cdm_policies.yaml"
    check_keys(settings, ("config_version", "policies"), label)
    if type(settings["config_version"]) is not int or settings["config_version"] != 1:
        raise ConfigurationError(f"{label}: config_version must be 1")
    rules = settings["policies"]
    expected = {f"rule_{number:02d}" for number in range(1, len(POLICY_IDS) + 1)}
    check_keys(rules, expected, f"{label}: policies")
    resolved = {}
    for number, policy_id in enumerate(POLICY_IDS, 1):
        name = f"rule_{number:02d}"
        rule = rules[name]
        check_keys(rule, ("id", "enabled", "when_true", "when_false"), f"{label}: {name}")
        if rule["id"] != policy_id:
            raise ConfigurationError(f"{label}: {name}.id must be {policy_id}")
        if type(rule["enabled"]) is not bool:
            raise ConfigurationError(f"{label}: {name}.enabled must be true or false")
        for field in ("when_true", "when_false"):
            if not isinstance(rule[field], str) or not rule[field].strip():
                raise ConfigurationError(f"{label}: {name}.{field} must be nonempty text")
        resolved[policy_id] = rule["enabled"]
    return resolved
