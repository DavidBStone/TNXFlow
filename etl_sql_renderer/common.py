"""Shared, standard-library-only SQL rendering helpers."""

from __future__ import annotations

import re
from collections.abc import Mapping

PLACEHOLDER_PATTERN = re.compile(r"__[A-Z][A-Z0-9_]*__")


class RendererError(ValueError):
    """Raised when a SQL template cannot be rendered safely."""


def sql_quote(value: str) -> str:
    """Escape a value for use inside a single-quoted SQL string literal."""
    return value.replace("'", "''")


def replace_regex_once(
    text: str,
    pattern: str,
    replacement: str,
    label: str,
    *,
    flags: int = re.MULTILINE,
) -> str:
    """Replace exactly one regex match or raise a clear rendering error."""
    rendered, count = re.subn(pattern, lambda _: replacement, text, flags=flags)
    if count != 1:
        raise RendererError(
            f"Expected exactly 1 {label} setting in SQL template, found {count}"
        )
    return rendered


def replace_literal_checked(
    text: str,
    old: str,
    new: str,
    label: str,
    *,
    expected_count: int | None = None,
) -> str:
    """Replace all literal occurrences after validating their count."""
    count = text.count(old)
    if expected_count is None and count == 0:
        raise RendererError(f"Missing {label} placeholder in SQL template")
    if expected_count is not None and count != expected_count:
        raise RendererError(
            f"Expected exactly {expected_count} {label} placeholders in SQL "
            f"template, found {count}"
        )
    return text.replace(old, new)


def replace_known_literals(
    text: str, replacements: Mapping[str, str]
) -> str:
    """Replace every occurrence of each known placeholder that is present."""
    for placeholder, value in replacements.items():
        if placeholder in text:
            text = replace_literal_checked(
                text, placeholder, value, placeholder
            )
    return text


def ensure_no_placeholders(text: str) -> str:
    """Return rendered SQL after verifying no placeholders remain."""
    unresolved = sorted(set(PLACEHOLDER_PATTERN.findall(text)))
    if unresolved:
        raise RendererError(
            "Unresolved SQL placeholders: " + ", ".join(unresolved)
        )
    return text


def replace_runtime_settings(
    text: str,
    *,
    threads: int,
    memory_limit: str,
    temp_dir: str,
    max_temp_size: str,
    spaced_equals: bool = True,
) -> str:
    """Replace DuckDB runtime settings shared by all renderers."""
    separator = " = " if spaced_equals else "="
    text = replace_regex_once(
        text,
        r"^PRAGMA\s+threads\s*=.*;$",
        f"PRAGMA threads{separator}{threads};",
        "PRAGMA threads",
    )
    text = replace_regex_once(
        text,
        r"^PRAGMA\s+memory_limit\s*=.*;$",
        f"PRAGMA memory_limit{separator}'{sql_quote(memory_limit)}';",
        "PRAGMA memory_limit",
    )
    text = replace_regex_once(
        text,
        r"^PRAGMA\s+temp_directory\s*=.*;$",
        f"PRAGMA temp_directory{separator}'{sql_quote(temp_dir)}';",
        "PRAGMA temp_directory",
    )
    return replace_regex_once(
        text,
        r"^SET\s+max_temp_directory_size\s*=.*;$",
        f"SET max_temp_directory_size = '{sql_quote(max_temp_size)}';",
        "max_temp_directory_size",
    )


def marker_positions(text: str, markers: Mapping[str, str]) -> dict[str, int]:
    """Return validated marker offsets keyed by their logical names."""
    positions: dict[str, int] = {}
    for name, marker in markers.items():
        count = text.count(marker)
        if count != 1:
            raise RendererError(
                f"Expected exactly 1 marker {marker}, found {count}"
            )
        positions[name] = text.index(marker)
    return positions
