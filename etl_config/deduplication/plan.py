"""Small policy plans for existing SQL phases; resources remain in machine.yaml."""

from ..validation import ConfigurationError


RULE_VERSION = "dedup_v1"

# Logical order, not instructions to write the clinical domains repeatedly.
TRANSFORMATION_ORDER = (
    "type_3_identity", "type_1_resolution", "type_2_classification",
    "type_2_maps", "domain_rewrite", "cleanup", "redating",
)


def build_plan(policy, cdm_policies):
    """Freeze configuration-only decisions; Type 3 presence is not known yet."""
    reassign = policy["type_2"]["reassignment"] == "reassign"
    redate = policy["type_2"]["redating"] == "redate"
    remove = policy["type_2"]["unlinked"] == "remove"
    return {
        "rule_version": RULE_VERSION,
        "bypass": not policy["enabled"],
        "type_1_resolve": policy["type_1"]["action"] == "resolve",
        "type_1_priority": list(policy["type_1"]["priority"]),
        "type_2_reassign": reassign,
        "type_2_redate": redate,
        "remove_unlinked": remove,
        "dateonly_cleanup": reassign and remove,
        "type_2_counts": reassign or redate or remove,
        "type_3_reassign_if_present": policy["type_3"]["action"] == "reassign",
        "encounter_eligibility": {
            name: cdm_policies[name]
            for name in ("include_trinetx_derived_clinical_events", "include_nlp_clinical_events")
        },
        "transformation_order": list(TRANSFORMATION_ORDER),
    }


def resolve_execution(plan, type_3_group_count, type_2_candidate_count=None):
    """Resolve a stage's scalar detection result without querying a database.

    Later SQL phases additionally skip work when their own candidate sets are empty.
    Counts stay in the existing worker waves; Type 3 maps compose with Type 2 maps
    before the existing domain rewrite/serial merge, never a second domain rewrite.
    """
    if type(type_3_group_count) is not int or type_3_group_count < 0:
        raise ConfigurationError("Type 3 group count must be a nonnegative integer")
    if (type_2_candidate_count is not None and
            (type(type_2_candidate_count) is not int or type_2_candidate_count < 0)):
        raise ConfigurationError("Type 2 candidate count must be a nonnegative integer")
    active = not plan["bypass"]
    type_3 = active and type_3_group_count > 0 and plan["type_3_reassign_if_present"]
    type_2_counts = active and plan["type_2_counts"] and type_2_candidate_count != 0
    return {
        **plan,
        "type_2_counts": type_2_counts,
        "type_2_reassign": type_2_counts and plan["type_2_reassign"],
        "type_2_redate": type_2_counts and plan["type_2_redate"],
        "remove_unlinked": type_2_counts and plan["remove_unlinked"],
        "dateonly_cleanup": type_2_counts and plan["dateonly_cleanup"],
        "patient_aware_counts": type_3_group_count > 0,
        "type_3_reassign": type_3,
        "type_3_counts": type_3,
        "run_count_workers": type_2_counts or type_3,
        "rewrite_domain_ids": (type_2_counts and plan["type_2_reassign"]) or type_3,
        "collect_redate_extrema": type_2_counts and plan["type_2_redate"],
    }
