"""Complete artifact manifests and structural validation without clinical exports."""

from contextlib import contextmanager
import csv
import hashlib
import json
import os
import shutil
from decimal import Decimal, InvalidOperation
from pathlib import Path
import subprocess
import tempfile
import uuid

from . import WorkflowError


MANIFEST_VERSION = 1


def existing_directory(path):
    path = Path(path).resolve()
    while not path.exists():
        path = path.parent
    return path if path.is_dir() else path.parent


def capacity_report(paths):
    """Inspect filesystems, never clinical file contents or work-tree contents."""
    result = []
    for name in ("nextflow_work_dir", "temp_dir", "dedup_csv_dir", "formatted_dir", "omop_dir"):
        directory = existing_directory(paths[name])
        usage = shutil.disk_usage(directory)
        result.append({"name": name, "path": paths[name], "filesystem_device": directory.stat().st_dev,
                       "free_bytes": usage.free, "total_bytes": usage.total})
    return result


def copy_file(source, target, preserve_timestamps=False):
    """Prefer reflinks; check capacity before falling back to a physical copy."""
    extra = ["--preserve=timestamps"] if preserve_timestamps else []
    result = subprocess.run(["cp", "--reflink=always", *extra, "--", str(source), str(target)],
                            stdin=subprocess.DEVNULL, capture_output=True)
    if not result.returncode:
        return
    required = Path(source).stat().st_size
    available = shutil.disk_usage(existing_directory(target)).free
    if required > available:
        raise WorkflowError(f"Insufficient space for artifact copy: {required} bytes required, {available} available at {target}")
    result = subprocess.run(["cp", "--reflink=never", *extra, "--", str(source), str(target)],
                            stdin=subprocess.DEVNULL, capture_output=True)
    if result.returncode:
        raise WorkflowError(f"Cannot copy artifact to {target}")


def fingerprint(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise WorkflowError(f"Duplicate JSON key: {key}")
        result[key] = value
    return result


def read_json(path):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"), object_pairs_hook=_unique_object)
    except (ValueError, OSError) as exc:
        raise WorkflowError(f"Cannot read JSON {path}: {exc}") from exc


def write_json(path, document):
    """Replace one JSON record atomically, removing private partials on error."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(document, handle, indent=2, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
        sync_directory(path.parent)
    finally:
        Path(temporary).unlink(missing_ok=True)


def sync_directory(path):
    directory = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def file_identity(path, allow_empty=False):
    """Cheap identity for large files; never hashes database or clinical contents."""
    path = Path(path).absolute()
    if not path.is_file():
        raise WorkflowError(f"Missing required file: {path}")
    stat = path.stat()
    if stat.st_size == 0 and not allow_empty:
        raise WorkflowError(f"Required file is empty: {path}")
    return {"path": str(path), "size": stat.st_size, "mtime_ns": stat.st_mtime_ns}


def identities(paths):
    return [file_identity(path) for path in sorted(set(paths))]


def sql_string(value):
    return "'" + str(value).replace("'", "''") + "'"


def sql_identifier(value):
    return '"' + str(value).replace('"', '""') + '"'


def duckdb_query(executable, database, sql):
    if not executable:
        raise WorkflowError("Structural validation requires the configured DuckDB executable")
    command = [str(executable), "-unsigned", "-batch", "-json"]
    if database:
        command += ["-readonly", str(database)]
    command += ["-c", sql]
    try:
        result = subprocess.run(command, stdin=subprocess.DEVNULL, capture_output=True, text=True)
    except OSError as exc:
        raise WorkflowError(f"Cannot launch DuckDB validation: {exc}") from exc
    if result.returncode:
        # Engine diagnostics can include source values; keep them out of control manifests.
        raise WorkflowError(f"DuckDB structural validation failed for {database or 'Parquet'} (exit {result.returncode})")
    try:
        return json.loads(result.stdout)
    except ValueError as exc:
        raise WorkflowError("DuckDB validation did not return JSON") from exc


def csv_header(path):
    with Path(path).open(newline="", encoding="utf-8-sig") as handle:
        header = next(csv.reader(handle), [])
    if not header or any(not field.strip() for field in header) or len(set(header)) != len(header):
        raise WorkflowError(f"Invalid or missing CSV header: {path}")
    return header


def validate_table_schemas(actual, required):
    """Require expected columns/types while allowing operator-added extensions."""
    if not isinstance(actual, dict):
        raise WorkflowError("Missing database schema validation")
    for table, columns in required.items():
        observed = actual.get(table, {})
        if not isinstance(observed, dict):
            raise WorkflowError(f"Missing database schema validation: {table}")
        for name, kinds in columns.items():
            allowed = (kinds,) if isinstance(kinds, str) else kinds
            if observed.get(name) not in allowed:
                raise WorkflowError(f"Unexpected or missing column type: {table}.{name}; expected {', '.join(allowed)}")


def validate_file(spec, path, executable):
    before = file_identity(path)
    details = {}
    if spec.kind == "csv":
        header = csv_header(path)
        if spec.columns and tuple(header) != spec.columns:
            raise WorkflowError(f"Unexpected columns for {spec.name}")
        details["columns"] = header
    elif spec.kind == "json":
        document = read_json(path)
        if not isinstance(document, dict):
            raise WorkflowError(f"Expected JSON object: {path}")
    elif spec.kind == "parquet":
        rows = duckdb_query(executable, None, f"DESCRIBE SELECT * FROM read_parquet({sql_string(path)});")
        columns = tuple(row["column_name"] for row in rows)
        if columns != spec.columns or any(row["column_type"] != "VARCHAR" for row in rows):
            raise WorkflowError(f"Unexpected formatted schema for {spec.name}")
        details["columns"] = list(columns)
    elif spec.kind == "duckdb":
        if Path(str(path) + ".wal").exists():
            raise WorkflowError(f"Database has an uncheckpointed WAL: {path}")
        rows = duckdb_query(executable, path,
                            "SELECT table_schema, table_name, table_type FROM information_schema.tables;")
        tables = {row["table_schema"] + "." + row["table_name"]: row["table_type"] for row in rows}
        missing = set(spec.tables) - tables.keys()
        if missing:
            raise WorkflowError(f"Missing tables in {spec.name}: {', '.join(sorted(missing))}")
        # Packaged OMOP tables must be stored locally, rather than external-source views.
        if spec.name == "Trinetx_OMOP_final.duckdb" and any(tables[name] != "BASE TABLE" for name in spec.tables):
            raise WorkflowError("Final database contains a required table implemented as a view")
        details["tables"] = sorted(spec.tables)
        if spec.table_schemas:
            rows = duckdb_query(executable, path,
                                "SELECT table_schema, table_name, column_name, data_type FROM information_schema.columns;")
            schemas = {table: {} for table in spec.table_schemas}
            for row in rows:
                table = row["table_schema"] + "." + row["table_name"]
                if table in schemas:
                    schemas[table][row["column_name"]] = row["data_type"]
            validate_table_schemas(schemas, spec.table_schemas)
            details["table_schemas"] = schemas
    else:
        raise WorkflowError(f"Unknown artifact kind: {spec.kind}")
    if file_identity(path) != before:
        raise WorkflowError(f"Artifact changed during validation: {path}")
    return {"name": spec.name, "kind": spec.kind, **before, "validation": details}


DQD_FLAGS = ("failed", "passed", "isError", "notApplicable")
DQD_NUMBERS = ("numViolatedRows", "numDenominatorRows", "pctViolatedRows", "thresholdValue")


def _dqd_value(value, field):
    if field in DQD_FLAGS:
        normalized = str(value).lower()
        if normalized in ("true", "t", "1", "1.0"):
            return True
        if normalized in ("false", "f", "0", "0.0"):
            return False
        raise WorkflowError(f"Invalid DQD flag: {field}")
    if value is None or value in ("", "NA"):
        return None
    if field in ("queryText", "error"):
        # DQD's CSV export replaces SQL/error line breaks and tabs with spaces.
        return str(value).translate(str.maketrans("\r\n\t", "   "))
    if field in DQD_NUMBERS:
        try:
            number = Decimal(str(value))
            if not number.is_finite():
                raise InvalidOperation
            return number
        except InvalidOperation as exc:
            raise WorkflowError(f"Invalid DQD numeric result: {field}") from exc
    return str(value)


def validate_dqd_reports(json_rows, csv_rows):
    """Compare report identities, flags and shared substantive result fields."""
    if not json_rows or not csv_rows:
        raise WorkflowError("DQD reports require nonempty check results")
    required = {"checkId", *DQD_FLAGS}
    if any(not isinstance(row, dict) or not required <= row.keys() for row in [*json_rows, *csv_rows]):
        raise WorkflowError("DQD reports are missing required check result fields")
    metrics = {"numViolatedRows", "numDenominatorRows", "pctViolatedRows"}
    # DQD omits unavailable JSON metrics for checks that errored; CSV keeps
    # their columns with empty cells. Successful checks must still supply them.
    if (any(not metrics <= row.keys() for row in csv_rows)
            or any(not metrics <= row.keys() and not _dqd_value(row["isError"], "isError")
                   for row in json_rows)):
        raise WorkflowError("DQD reports are missing required check result fields")
    fields = sorted((set.union(*(set(row) for row in json_rows))
                     & set.union(*(set(row) for row in csv_rows))) | metrics)
    # Group duplicate check IDs by their nonnumeric values, then compare numeric
    # results as multisets. DQD JSON rounds percentages to four decimal places.
    numeric = [name for name in fields if name in DQD_NUMBERS]
    text = [name for name in fields if name not in numeric]

    def grouped(rows):
        result = {}
        for row in rows:
            key = tuple(_dqd_value(row.get(name), name) for name in text)
            result.setdefault(key, []).append(tuple(_dqd_value(row.get(name), name) for name in numeric))
        return result

    left, right = grouped(json_rows), grouped(csv_rows)
    if left.keys() != right.keys():
        raise WorkflowError("DQD JSON/CSV identities, flags or result text differ")
    for key, expected in left.items():
        remaining = list(right[key])
        for row in expected:
            match = next((index for index, candidate in enumerate(remaining) if all(
                a == b or (name == "pctViolatedRows" and a is not None and b is not None
                           and abs(a - b) <= max(Decimal("0.00005"), Decimal("1e-9") * max(abs(a), abs(b))))
                for name, a, b in zip(numeric, row, candidate))), None)
            if match is None:
                raise WorkflowError("DQD JSON/CSV numeric results or row counts differ")
            remaining.pop(match)
        if remaining:
            raise WorkflowError("DQD JSON/CSV row counts differ")


def validate_dqd(sources, executable):
    json_rows = read_json(sources["dqd_json"]).get("CheckResults")
    if not isinstance(json_rows, list) or not json_rows:
        raise WorkflowError("DQD JSON is missing nonempty CheckResults")
    with Path(sources["dqd_csv"]).open(newline="", encoding="utf-8-sig") as handle:
        # R write.table uses backslash-escaped quotes, rather than CSV's
        # doubled quotes. Convert only those escapes; preserve SQL backslashes.
        csv_rows = list(csv.DictReader(line.replace('\\"', '""') for line in handle))
    if not csv_rows:
        raise WorkflowError("DQD CSV is empty")
    validate_dqd_reports(json_rows, csv_rows)
    report_schema = duckdb_query(executable, None,
        f"DESCRIBE SELECT * FROM read_csv_auto({sql_string(sources['dqd_csv'])}, header=true);")
    imported_schema = duckdb_query(executable, sources["Trinetx_OMOP_final.duckdb"],
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_schema='dqd_results' AND table_name='dqdashboard_results';")
    table = "dqd_results.dqdashboard_results"
    validate_table_schemas({table: {row["column_name"]: row["data_type"] for row in imported_schema}},
                           {table: {row["column_name"]: row["column_type"] for row in report_schema}})
    columns = ", ".join(sql_identifier(key) for key in csv_rows[0])
    csv_sql = f"SELECT {columns} FROM read_csv_auto({sql_string(sources['dqd_csv'])}, header=true)"
    db_sql = f"SELECT {columns} FROM dqd_results.dqdashboard_results"
    sql = f"""SELECT (SELECT COUNT(*) FROM (({csv_sql}) EXCEPT ALL ({db_sql})))
        + (SELECT COUNT(*) FROM (({db_sql}) EXCEPT ALL ({csv_sql}))) AS differences;"""
    rows = duckdb_query(executable, sources["Trinetx_OMOP_final.duckdb"], sql)
    if rows[0]["differences"] != 0:
        raise WorkflowError("Imported DQD results do not match the CSV report")


def validate_duplicate_summary(sources, executable):
    """Compare the three aggregate report rows, without exporting source rows."""
    columns = ("duplicate_definition", "duplicate_group_count", "duplicate_row_count",
               "total_encounters", "duplicate_row_pct_of_total_encounters")
    selected = ", ".join(sql_identifier(name) for name in columns)
    types = ("VARCHAR", "HUGEINT", "HUGEINT", "HUGEINT", "DOUBLE")
    schema = ", ".join(f"{sql_string(name)}: {sql_string(kind)}"
                       for name, kind in zip(columns, types))
    csv_sql = (f"SELECT {selected} FROM read_csv({sql_string(sources['summary'])}, "
               f"header=true, columns={{{schema}}})")
    db_sql = f"SELECT {selected} FROM dupcheck.summary_statistics"
    sql = f"""SELECT (SELECT COUNT(*) FROM dupcheck.summary_statistics) AS summary_rows,
        (SELECT COUNT(*) FROM (({csv_sql}) EXCEPT ALL ({db_sql})))
        + (SELECT COUNT(*) FROM (({db_sql}) EXCEPT ALL ({csv_sql}))) AS differences;"""
    rows = duckdb_query(executable, sources["trinetx_duplicate_check.duckdb"], sql)
    if rows[0]["summary_rows"] != 3 or rows[0]["differences"] != 0:
        raise WorkflowError("Duplicate CSV must match all three database summary rows")


def build_manifest(contract, executable=None, sources=None, provenance=None):
    """Validate the exact output set; sources may point to private worker files."""
    expected = {spec.name: spec for spec in contract.outputs}
    if not expected or len(expected) != len(contract.outputs):
        raise WorkflowError("Stage requires a nonempty output set with unique names")
    sources = sources if sources is not None else {name: spec.path for name, spec in expected.items()}
    if not isinstance(sources, dict) or any(not isinstance(p, str) or not p for p in sources.values()):
        raise WorkflowError("Output sources must map artifact names to nonempty file paths")
    if set(sources) != set(expected):
        raise WorkflowError(f"Output set mismatch; missing={sorted(set(expected) - set(sources))}, unexpected={sorted(set(sources) - set(expected))}")
    if len({str(Path(p).resolve()) for p in sources.values()}) != len(sources):
        raise WorkflowError("Two required outputs refer to the same file")
    entries = [validate_file(spec, sources[name], executable) for name, spec in expected.items()]
    if contract.stage == "DUPLICATE_CHECK":
        validate_duplicate_summary(sources, executable)
    if contract.stage == "OMOP_DQD":
        validate_dqd(sources, executable)
    if any(file_identity(entry["path"]) != {key: entry[key] for key in ("path", "size", "mtime_ns")} for entry in entries):
        raise WorkflowError("Output set changed during validation")
    document = {"manifest_version": MANIFEST_VERSION, "contract_version": contract.version,
                "stage": contract.stage, "report_id": contract.report_id,
                "artifacts": entries, "provenance": provenance or {}}
    document["manifest_id"] = fingerprint(document)
    return document


def validate_manifest(document, contract):
    """Recheck retained files using metadata; no database scans during reuse."""
    if not isinstance(document, dict) or document.get("manifest_version") != MANIFEST_VERSION:
        raise WorkflowError("Unsupported artifact manifest version")
    if document.get("stage") != contract.stage or document.get("contract_version") != contract.version:
        raise WorkflowError("Artifact manifest does not match the stage contract")
    if document.get("manifest_id") != fingerprint({k: v for k, v in document.items() if k != "manifest_id"}):
        raise WorkflowError("Artifact manifest fingerprint is invalid")
    entries = document.get("artifacts", [])
    if not isinstance(entries, list) or any(not isinstance(entry, dict) for entry in entries):
        raise WorkflowError("Artifact manifest requires a list of artifact objects")
    if document.get("report_id") != contract.report_id:
        raise WorkflowError("Artifact manifest identifies a different DQD report pair")
    expected = {spec.name: spec for spec in contract.outputs}
    if len(entries) != len(expected) or {entry.get("name") for entry in entries} != set(expected):
        raise WorkflowError("Artifact manifest does not contain the complete output set")
    for entry in entries:
        validate_artifact(entry, expected[entry["name"]])
    return document


def validate_artifact(entry, spec):
    """Check one published file against its saved validation and metadata."""
    if entry.get("kind") != spec.kind or entry.get("path") != str(Path(spec.path).absolute()):
        raise WorkflowError(f"Unexpected artifact path or kind: {spec.name}")
    validation = entry.get("validation")
    if not isinstance(validation, dict):
        raise WorkflowError(f"Missing artifact validation: {spec.name}")
    if spec.columns and tuple(validation.get("columns", ())) != spec.columns:
        raise WorkflowError(f"Missing schema validation: {spec.name}")
    if spec.tables and set(validation.get("tables", ())) != set(spec.tables):
        raise WorkflowError(f"Missing table validation: {spec.name}")
    if spec.table_schemas:
        validate_table_schemas(validation.get("table_schemas", {}), spec.table_schemas)
    if file_identity(entry["path"]) != {key: entry.get(key) for key in ("path", "size", "mtime_ns")}:
        raise WorkflowError(f"Published artifact changed: {spec.path}")
    if spec.kind == "duckdb" and Path(spec.path + ".wal").exists():
        raise WorkflowError(f"Published database has a WAL: {spec.path}")


def recover_publication(journal_path, committed=False):
    """Restore an interrupted installation, or clean backups after a committed one."""
    journal_path = Path(journal_path)
    if not journal_path.exists():
        return
    journal = read_json(journal_path)
    for item in reversed(journal["files"]):
        target, staged = Path(item["target"]), Path(item["staged"])
        backup = Path(item["backup"]) if item["backup"] else None
        if not committed:
            if backup and backup.exists():
                os.replace(backup, target)
            elif not item["previous"] and not staged.exists():
                target.unlink(missing_ok=True)
        staged.unlink(missing_ok=True)
        if backup:
            backup.unlink(missing_ok=True)
        sync_directory(target.parent)
    journal_path.unlink()
    sync_directory(journal_path.parent)


@contextmanager
def publication(definition, sources, executable, provenance, journal_path, started_record,
                parent_state=None, committed_check=None, reused=None):
    """Validate, copy into destination filesystems, install, and support rollback.

    The caller holds the state lock and commits completion inside this context.
    Source worker artifacts survive publication for Nextflow resume.
    """
    validated = build_manifest(definition, executable, sources, provenance)
    journal_path = Path(journal_path)
    if journal_path.exists():
        raise WorkflowError("An earlier publication must be recovered before another installation")
    files = []
    journal = {"stage": definition.stage, "started_record": started_record,
               "files": files, "parent_state": parent_state}
    try:
        for spec, entry in zip(definition.outputs, validated["artifacts"]):
            source, target = Path(entry["path"]), Path(spec.path)
            if source.resolve() == target.resolve():
                if definition.stage not in ("RAW_DEDUP", "FORMAT_TRINETX") or spec.name not in (reused or {}):
                    raise WorkflowError(f"Publication requires a private source output: {target}")
                validate_artifact(reused[spec.name], spec)
                continue
            if target.is_symlink() or target.resolve() in {Path(p).resolve() for p in definition.inputs if str(p) != spec.path}:
                raise WorkflowError(f"Output destination overlaps an input or is a symlink: {target}")
            if spec.kind == "duckdb" and Path(str(target) + ".wal").exists():
                raise WorkflowError(f"Destination database has a WAL: {target}")
            target.parent.mkdir(parents=True, exist_ok=True)
            suffix = uuid.uuid4().hex
            staged = target.parent / f".{target.name}.{suffix}.install"
            backup = target.parent / f".{target.name}.{suffix}.rollback" if target.exists() else None
            previous = file_identity(target, allow_empty=True) if target.exists() else None
            item = {"target": str(target), "staged": str(staged),
                    "backup": str(backup) if backup else None, "previous": previous}
            files.append(item)
            write_json(journal_path, journal)
            # Reflinks avoid copying large databases where the filesystem supports them.
            copy_file(source, staged, preserve_timestamps=True)
            if not staged.is_file() or staged.stat().st_size != entry["size"]:
                raise WorkflowError(f"Cannot stage published output: {target}")
            if file_identity(source) != {key: entry[key] for key in ("path", "size", "mtime_ns")}:
                raise WorkflowError(f"Worker output changed during publication: {source}")
            with staged.open("rb") as handle:
                os.fsync(handle.fileno())
            if backup:
                os.link(target, backup)
        for item in files:
            target = Path(item["target"])
            actual = file_identity(target, allow_empty=True) if target.exists() else None
            if actual != item["previous"]:
                raise WorkflowError(f"Destination changed during publication: {target}")
            os.replace(item["staged"], target)
            sync_directory(target.parent)
        installed = build_manifest(definition, executable, provenance=provenance)
        for spec in definition.outputs:
            if spec.name in (reused or {}):
                validate_artifact(reused[spec.name], spec)
        yield installed
    except BaseException:
        committed = committed_check() if committed_check else False
        recover_publication(journal_path, committed=committed)
        raise
    else:
        recover_publication(journal_path, committed=True)
