"""Version 1 paths schema; resolution never reads clinical file contents."""
import os
from pathlib import Path

from .validation import ConfigurationError

SOURCES = ("project_dir", "etl_dir", "sql_dir", "r_dir", "raw_dir", "vocab_dir")
DERIVED_PATHS = {
    "dedup_csv_dir": ("output_root", "dedup"),
    "formatted_dir": ("output_root", "formatted"),
    "omop_dir": ("output_root", "OMOP"),
    "dqd_output_dir": ("omop_dir", "DQD"),
    "logs_dir": ("output_root", "logs"),
    "nextflow_dir": ("output_root", "nextflow"),
    "state_dir": ("nextflow_dir", "state"),
    "nextflow_work_dir": ("temp_dir", "work"),
    "nextflow_cache_dir": ("nextflow_dir", ".nextflow"),
    "nextflow_logs_dir": ("nextflow_dir", "logs"),
}
PATH_KEYS = (*SOURCES, "output_root", "temp_dir", *DERIVED_PATHS)
REQUIRED_KEYS = ("config_version", *SOURCES, "output_root", "temp_dir")
EXECUTION_HELPERS = ("dedup_trinetx.sh", "run_duckdb.sh", "run_omop_data_quality_check.sh")
SQL_FILES = ("format_trinetx.sql", "trinetx_duplicate_check.sql", "trinetx_deduplication.sql",
             "build_cdm.sql", "final_omop_build.sql")


def _fail(message):
    raise ConfigurationError(f"paths.yaml: {message}")


def resolve_paths(settings, launch_dir):
    if not isinstance(settings, dict) or any(not isinstance(key, str) for key in settings):
        _fail("expected a mapping with string keys")
    missing = set(REQUIRED_KEYS) - settings.keys()
    unknown = settings.keys() - {"config_version", *PATH_KEYS}
    if missing or unknown:
        details = []
        if missing:
            details.append("missing keys: " + ", ".join(sorted(missing)))
        if unknown:
            details.append("unknown keys: " + ", ".join(sorted(unknown)))
        _fail("; ".join(details))
    if type(settings["config_version"]) is not int or settings["config_version"] != 1:
        _fail("config_version must be integer 1")
    paths = {}
    for key in PATH_KEYS:
        if key not in settings:
            parent, child = DERIVED_PATHS[key]
            try:
                paths[key] = (paths[parent] / child).resolve()
            except (OSError, RuntimeError) as exc:
                _fail(f"{key}: cannot resolve path: {exc}")
            continue
        value = settings[key]
        if not isinstance(value, str) or not value.strip():
            _fail(f"{key} must be a nonempty directory path")
        if value.startswith("~") or any(c in value for c in ('$','`','\n','\r','\0')):
            _fail(f"{key}: shell expansion and control characters are unsupported")
        try:
            path = Path(value)
            if key in DERIVED_PATHS and not path.is_absolute():
                parent, _ = DERIVED_PATHS[key]
                if key == "nextflow_work_dir":
                    parent = "nextflow_dir"
                paths[key] = (paths[parent] / path).resolve()
            else:
                paths[key] = (Path(launch_dir) / path).resolve()
        except (OSError, RuntimeError) as exc:
            _fail(f"{key}: cannot resolve path: {exc}")
    if any(c in str(paths["nextflow_work_dir"]) for c in ('"', '\\')):
        _fail("nextflow_work_dir contains unsupported shell characters")

    destinations = [k for k in PATH_KEYS if k not in SOURCES]
    for key in destinations:
        dest = paths[key]
        # Data/vocabulary trees must never contain outputs or vice versa.
        for source in ("raw_dir", "vocab_dir"):
            src = paths[source]
            if dest == src or src in dest.parents or dest in src.parents:
                _fail(f"{key} overlaps {source}")
        # Source trees may contain distinct runtime subdirectories (repo-local
        # outputs), but destinations must not equal or contain source roots.
        for source in ("project_dir", "etl_dir", "sql_dir", "r_dir"):
            src = paths[source]
            if dest == src or dest in src.parents:
                _fail(f"{key} equals or contains source directory {source}")
        for other in destinations:
            if other == key:
                continue
            child = paths[other]
            allowed = key == "output_root" or (key == "omop_dir" and other == "dqd_output_dir") or (
                key == "temp_dir" and other == "nextflow_work_dir") or (
                key == "nextflow_dir" and other in (
                    "state_dir", "nextflow_work_dir", "nextflow_cache_dir", "nextflow_logs_dir"))
            if child == dest or (dest in child.parents and not allowed):
                _fail(f"{key} conflicts with {other}")

    # Internal snapshots use this fixed child; users cannot redirect them.
    try:
        snapshots = (paths["nextflow_dir"] / "runs").resolve()
    except (OSError, RuntimeError) as exc:
        _fail(f"reserved snapshot directory cannot be resolved: {exc}")
    for key in PATH_KEYS:
        if key in ("output_root", "nextflow_dir"):
            continue
        path = paths[key]
        if path == snapshots or snapshots in path.parents:
            _fail(f"{key} conflicts with reserved snapshot directory {snapshots}")

    for key, path in paths.items():
        if key in SOURCES:
            if not path.is_dir() or not os.access(path, os.R_OK | os.X_OK):
                _fail(f"missing or unreadable {key}: {path}")
        else:
            ancestor = path
            while not ancestor.exists():
                ancestor = ancestor.parent
            if not ancestor.is_dir() or not os.access(ancestor, os.W_OK | os.X_OK):
                _fail(f"{key}: destination/ancestor is not a writable directory: {ancestor}")
    return {key: str(value) for key, value in paths.items()}


def validate_source_files(paths, workflow_dir):
    if Path(paths["project_dir"]) != Path(workflow_dir).resolve():
        _fail("project_dir must identify the workflow installed with this launcher")
    required = [("etl_dir", name) for name in EXECUTION_HELPERS]
    required += [("sql_dir", name) for name in SQL_FILES]
    required += [("r_dir", "omop_data_quality_check.R"),
                 ("project_dir", "main.nf"),
                 ("project_dir", "nextflow.config"),
                 ("project_dir", "bin/MAIN_launch_etl.sh"),
                 ("project_dir", "bin/etl_preflight.sh"),
                 ("project_dir", "etl_config_resolver/__main__.py"),
                 ("project_dir", "etl_config_resolver/workers.py"),
                 ("project_dir", "etl_sql_renderer/__main__.py"),
                 ("project_dir", "etl_workflow/__main__.py")]
    for key, name in required:
        path = Path(paths[key]) / name
        if not path.is_file() or not os.access(path, os.R_OK):
            _fail(f"missing or unreadable pipeline file: {path}")
