"""Render duplicate-check SQL."""

from dataclasses import dataclass

from ..common import (
    ensure_no_placeholders,
    replace_regex_once,
    replace_runtime_settings,
    sql_quote,
)


@dataclass(frozen=True)
class Settings:
    threads: int
    memory_limit: str
    temp_dir: str
    max_temp_size: str
    tnx_dir: str


def render_sql(template: str, settings: Settings) -> str:
    text = replace_runtime_settings(
        template,
        threads=settings.threads,
        memory_limit=settings.memory_limit,
        temp_dir=settings.temp_dir,
        max_temp_size=settings.max_temp_size,
        spaced_equals=False,
    )
    text = replace_regex_once(
        text,
        r"^SET\s+VARIABLE\s+tnx_dir\s*=.*;$",
        f"SET VARIABLE tnx_dir = '{sql_quote(settings.tnx_dir)}';",
        "SET VARIABLE tnx_dir",
    )
    return ensure_no_placeholders(text)
