"""Render final OMOP packaging SQL."""

from dataclasses import dataclass

from ..common import (
    ensure_no_placeholders,
    replace_known_literals,
    replace_regex_once,
    replace_runtime_settings,
    sql_quote,
)


@dataclass(frozen=True)
class Settings:
    source_db: str
    raw_dir: str
    vocab_dir: str
    output_db: str
    run_id: str
    threads: int
    memory_limit: str
    temp_dir: str
    max_temp_size: str


def render_sql(template: str, settings: Settings) -> str:
    text = replace_runtime_settings(
        template,
        threads=settings.threads,
        memory_limit=settings.memory_limit,
        temp_dir=settings.temp_dir,
    )
    text = replace_regex_once(
        text,
        r"^SET\s+max_temp_directory_size\s*=.*;$",
        "SET max_temp_directory_size = "
        f"'{sql_quote(settings.max_temp_size)}';",
        "max_temp_directory_size",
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
    return ensure_no_placeholders(text)
