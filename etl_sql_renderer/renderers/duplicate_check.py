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
    phase: str = "all"
    patient_aware: bool = False
    summary_csv: str = ""


def render_sql(template: str, settings: Settings) -> str:
    marker = "-- >>> COUNTS START"
    if template.count(marker) != 1:
        raise ValueError("Duplicate-check count phase marker missing or repeated")
    detection, counts = template.split(marker)
    if settings.phase == "detect":
        template = detection
    elif settings.phase == "counts":
        template = template[:template.index("-- >>> DETECT START")] + counts
    else:
        raise ValueError(f"Unsupported duplicate-check phase: {settings.phase}")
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
    for label, alias in (("D", "d"), ("MD", "md"), ("MI", "mi"), ("ME", "me")):
        text = text.replace(
            f"__PATIENT_JOIN_{label}__",
            f"AND {alias}.patient_id = t2.patient_id" if settings.patient_aware else "",
        )
    text = text.replace("__SUMMARY_CSV__", sql_quote(settings.summary_csv))
    return ensure_no_placeholders(text)
