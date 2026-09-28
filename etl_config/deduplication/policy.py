"""Validate the fixed deduplication YAML and resolve effective actions."""

from ..validation import ConfigurationError, check_keys


VISIT_TYPES = ("IMP", "NONAC", "SS", "OBSENC", "EMER", "AMB", "HH", "VR", "PRENC")


def resolve_policy(settings):
    label = "deduplication_policy.yaml"
    check_keys(settings, ("config_version", "enabled", "type_1", "type_2", "type_3"), label)
    if type(settings["config_version"]) is not int or settings["config_version"] != 1:
        raise ConfigurationError(f"{label}: config_version must be 1")
    if type(settings["enabled"]) is not bool:
        raise ConfigurationError(f"{label}: enabled must be true or false")

    choices = {
        "type_1": {"action": ("resolve", "retain")},
        "type_2": {
            "reassignment": ("reassign", "retain"),
            "redating": ("redate", "retain"),
            "unlinked": ("remove", "retain"),
        },
        "type_3": {"action": ("reassign", "retain")},
    }
    resolved = {"config_version": 1, "enabled": settings["enabled"]}
    # Validate every supplied value, even when bypass makes it inactive.
    for group, actions in choices.items():
        required = (*actions, "priority") if group == "type_1" else tuple(actions)
        check_keys(settings[group], required, f"{label}: {group}")
        resolved[group] = {}
        for name, allowed in actions.items():
            value = settings[group][name]
            if not isinstance(value, str) or value not in allowed:
                raise ConfigurationError(
                    f"{label}: {group}.{name} must be {' or '.join(allowed)}"
                )
            resolved[group][name] = value if settings["enabled"] else "retain"

    priority = settings["type_1"]["priority"]
    if (not isinstance(priority, list) or len(priority) != len(VISIT_TYPES)
            or any(not isinstance(value, str) for value in priority)
            or set(priority) != set(VISIT_TYPES)):
        raise ConfigurationError(
            f"{label}: type_1.priority must contain each of {', '.join(VISIT_TYPES)} exactly once"
        )
    # An inactive ranking has no transformation effect; supplied still records it.
    resolved["type_1"]["priority"] = (
        list(priority) if resolved["type_1"]["action"] == "resolve" else []
    )
    return resolved
