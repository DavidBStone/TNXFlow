"""Validation primitives shared by configuration domains."""


class ConfigurationError(ValueError):
    """A user-actionable configuration error."""


def check_keys(value, required, label):
    if not isinstance(value, dict) or any(not isinstance(k, str) for k in value):
        raise ConfigurationError(f"{label}: expected a mapping with string keys")
    missing, unknown = set(required) - value.keys(), value.keys() - set(required)
    if missing or unknown:
        details = []
        if missing:
            details.append("missing keys: " + ", ".join(sorted(missing)))
        if unknown:
            details.append("unknown keys: " + ", ".join(sorted(unknown)))
        raise ConfigurationError(f"{label}: {'; '.join(details)}")
