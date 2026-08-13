#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat >&2 <<'USAGE'
Usage: run_trinetx_duplicate_check.sh

Environment overrides:
  DUCKDB_BIN                 DuckDB CLI path
  TNX_DIR                    Formatted TriNetX parquet directory
  THREADS                    DuckDB thread count (default: 48)
  MEM_LIMIT                  DuckDB memory limit (default: 460GB)
  TEMP_BASE                  Base directory for generated spill directories
  TEMP_DIR                   Explicit DuckDB spill directory override
  DB_FILE                    DuckDB database file path
  SQL_FILE                   SQL script path
  LOG_DIR                    Log directory
  LOCK_RETRY_COUNT           Number of retries if DuckDB database is locked
  LOCK_RETRY_SLEEP_SEC       Seconds to wait between lock retries
USAGE
  exit 2
}

if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
  usage
fi

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" >/dev/null 2>&1 && pwd)"
TNX_DIR="${TNX_DIR:-/mnt/dev/sda1/Trinetx_2025_formatted}"
THREADS="${THREADS:-48}"
MEM_LIMIT="${MEM_LIMIT:-460GB}"
TEMP_BASE="${TEMP_BASE:-/mnt/dev/nvme1n1p1/tmp_duckdb_trinetx}"
DUCKDB_BIN="${DUCKDB_BIN:-/home/davidbstone_admin/.duckdb/cli/1.4.4/duckdb}"
SQL_FILE="${SQL_FILE:-$SCRIPT_DIR/trinetx_duplicate_check.sql}"
DB_FILE="${DB_FILE:-$TNX_DIR/trinetx_duplicate_check.duckdb}"
LOG_DIR="${LOG_DIR:-$SCRIPT_DIR/logs}"
LOCK_RETRY_COUNT="${LOCK_RETRY_COUNT:-20}"
LOCK_RETRY_SLEEP_SEC="${LOCK_RETRY_SLEEP_SEC:-30}"

STAMP="$(date +%F_%H%M%S)"
if [[ -z "${TEMP_DIR:-}" ]]; then
  TEMP_DIR="$TEMP_BASE/duplicate_check_${STAMP}_$$"
  CLEAN_TEMP_DIR=1
else
  CLEAN_TEMP_DIR=0
fi
LOG_FILE="$LOG_DIR/trinetx_duplicate_check_${STAMP}.log"
WORKDIR="$(mktemp -d "$TNX_DIR/.tmp_duplicate_check_XXXXXXXX")"
RENDERED_SQL="$WORKDIR/trinetx_duplicate_check_rendered.sql"
RUN_OUTPUT="$WORKDIR/duckdb_run.out"

mkdir -p "$LOG_DIR" "$TEMP_DIR" "$(dirname "$DB_FILE")"

cleanup() {
  local status=$?
  trap - EXIT INT TERM HUP
  rm -rf "$WORKDIR"
  if [[ "$CLEAN_TEMP_DIR" == "1" ]]; then
    rm -rf "$TEMP_DIR"
  fi
  exit "$status"
}
trap cleanup EXIT INT TERM HUP

[[ -f "$DUCKDB_BIN" ]] || { echo "DuckDB binary not found: $DUCKDB_BIN" >&2; exit 2; }
[[ -x "$DUCKDB_BIN" ]] || { echo "DuckDB binary is not executable: $DUCKDB_BIN" >&2; exit 2; }
[[ -d "$TNX_DIR" ]] || { echo "Missing TNX_DIR: $TNX_DIR" >&2; exit 2; }
[[ -f "$TNX_DIR/encounter.parquet" ]] || { echo "Missing encounter parquet in $TNX_DIR" >&2; exit 2; }
[[ -f "$TNX_DIR/lab_result.parquet" ]] || { echo "Missing lab_result parquet in $TNX_DIR" >&2; exit 2; }
[[ -f "$TNX_DIR/vitals_signs.parquet" ]] || { echo "Missing vitals_signs parquet in $TNX_DIR" >&2; exit 2; }
[[ -f "$TNX_DIR/medication_drug.parquet" ]] || { echo "Missing medication_drug parquet in $TNX_DIR" >&2; exit 2; }
[[ -f "$TNX_DIR/medication_ingredient.parquet" ]] || { echo "Missing medication_ingredient parquet in $TNX_DIR" >&2; exit 2; }
[[ -f "$TNX_DIR/diagnosis.parquet" ]] || { echo "Missing diagnosis parquet in $TNX_DIR" >&2; exit 2; }
[[ -f "$TNX_DIR/procedure.parquet" ]] || { echo "Missing procedure parquet in $TNX_DIR" >&2; exit 2; }
[[ -f "$SQL_FILE" ]] || { echo "Missing SQL file: $SQL_FILE" >&2; exit 2; }

cp "$SQL_FILE" "$RENDERED_SQL"

python3 - "$RENDERED_SQL" "$THREADS" "$MEM_LIMIT" "$TEMP_DIR" "$TNX_DIR" <<'PY'
import re
import sys
from pathlib import Path


def sql_quote(value: str) -> str:
    return value.replace("'", "''")


path, threads, mem_limit, temp_dir, tnx_dir = sys.argv[1:]
p = Path(path)
s = p.read_text()


def replace_one(pattern: str, replacement: str, label: str) -> None:
    global s
    s, count = re.subn(pattern, replacement, s, flags=re.MULTILINE)
    if count != 1:
        raise SystemExit(f"Expected exactly 1 {label} setting in SQL template, found {count}")


replace_one(r"^PRAGMA\s+threads\s*=.*;$", f"PRAGMA threads={threads};", "PRAGMA threads")
replace_one(r"^PRAGMA\s+memory_limit\s*=.*;$", f"PRAGMA memory_limit='{sql_quote(mem_limit)}';", "PRAGMA memory_limit")
replace_one(r"^PRAGMA\s+temp_directory\s*=.*;$", f"PRAGMA temp_directory='{sql_quote(temp_dir)}';", "PRAGMA temp_directory")
replace_one(r"^SET\s+VARIABLE\s+tnx_dir\s*=.*;$", f"SET VARIABLE tnx_dir = '{sql_quote(tnx_dir)}';", "SET VARIABLE tnx_dir")

p.write_text(s)
PY

{
  echo "== TriNetX duplicate check =="
  echo "START                  : $(date --iso-8601=seconds)"
  echo "DUCKDB                 : $DUCKDB_BIN"
  echo "SQL_FILE               : $SQL_FILE"
  echo "RENDERED               : $RENDERED_SQL"
  echo "TNX_DIR                : $TNX_DIR"
  echo "DB_FILE                : $DB_FILE"
  echo "THREADS                : $THREADS"
  echo "MEM_LIMIT              : $MEM_LIMIT"
  echo "TEMP_DIR               : $TEMP_DIR"
  echo "LOCK_RETRY_COUNT       : $LOCK_RETRY_COUNT"
  echo "LOCK_RETRY_SLEEP_SEC   : $LOCK_RETRY_SLEEP_SEC"
  echo "LOG_FILE               : $LOG_FILE"
  echo "Disk free              :"
  df -h "$TNX_DIR" "$TEMP_DIR"
} | tee "$LOG_FILE"

attempt=1
while true; do
  : > "$RUN_OUTPUT"
  echo "Launching DuckDB attempt $attempt..." | tee -a "$LOG_FILE"

  set +e
  /usr/bin/time -f 'elapsed_sec=%e cpu_pct=%P max_rss_kb=%M' \
    "$DUCKDB_BIN" "$DB_FILE" -f "$RENDERED_SQL" </dev/null >"$RUN_OUTPUT" 2>&1
  cmd_status=$?
  set -e

  echo "DuckDB attempt $attempt exit_code=$cmd_status" | tee -a "$LOG_FILE"

  if [[ "$cmd_status" -eq 0 ]]; then
    cat "$RUN_OUTPUT" | tee -a "$LOG_FILE"
    break
  fi

  cat "$RUN_OUTPUT" | tee -a "$LOG_FILE"

  if grep -q 'Conflicting lock is held' "$RUN_OUTPUT" && [[ "$attempt" -lt "$LOCK_RETRY_COUNT" ]]; then
    echo "DuckDB database lock detected. Retry $attempt of $LOCK_RETRY_COUNT after ${LOCK_RETRY_SLEEP_SEC}s." | tee -a "$LOG_FILE" >&2
    sleep "$LOCK_RETRY_SLEEP_SEC"
    attempt=$((attempt + 1))
    continue
  fi

  echo "Duplicate check failed. See log: $LOG_FILE" | tee -a "$LOG_FILE" >&2
  exit 1
done

{
  echo "END                    : $(date --iso-8601=seconds)"
  echo "STATUS                 : success"
} | tee -a "$LOG_FILE"
