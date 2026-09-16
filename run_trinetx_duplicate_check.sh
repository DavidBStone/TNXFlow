#!/usr/bin/env bash
set -euo pipefail

###############################################################################
# Initialization
###############################################################################

# Detects duplicate TriNetX encounters and counts linked clinical records.
[[ $# -eq 0 ]] || { echo "This wrapper accepts no command-line arguments; run it through Nextflow." >&2; exit 2; }

TNX_DIR="${TNX_DIR:?Set TNX_DIR through Nextflow}"
THREADS="${THREADS:-48}"
MEM_LIMIT="${MEM_LIMIT:-460GB}"
TEMP_BASE="${TEMP_BASE:?Set TEMP_BASE through Nextflow}"
DUCKDB_BIN="${DUCKDB_BIN:?Set DUCKDB_BIN through Nextflow}"
SQL_FILE="${SQL_FILE:?Set SQL_FILE through Nextflow}"
DB_FILE="$TNX_DIR/trinetx_duplicate_check.duckdb"
LOG_DIR="${LOG_DIR:?Set LOG_DIR through Nextflow}"
LOCK_RETRY_COUNT="${LOCK_RETRY_COUNT:-20}"
LOCK_RETRY_SLEEP_SEC="${LOCK_RETRY_SLEEP_SEC:-30}"
REQUIRED_TABLES=(encounter lab_result vitals_signs medication_drug medication_ingredient diagnosis procedure)

STAMP="$(date +%F_%H%M%S)"
START_EPOCH="$(date +%s)"

###############################################################################
# Working directories and cleanup
###############################################################################

TEMP_DIR="$TEMP_BASE/duplicate_check_${STAMP}_$$"
LOG_FILE="$LOG_DIR/trinetx_duplicate_check_${STAMP}.log"

mkdir -p "$LOG_DIR" "$TEMP_DIR" "$(dirname "$DB_FILE")"
rm -f "$DB_FILE" "$DB_FILE.wal"

WORKDIR="$(mktemp -d "$TEMP_DIR/.tmp_duplicate_check_XXXXXXXX")"
RENDERED_SQL="$WORKDIR/trinetx_duplicate_check_rendered.sql"
RUN_OUTPUT="$WORKDIR/duckdb_run.out"

cleanup() {
  local status=$?
  trap - EXIT INT TERM HUP
  if [[ "$status" -ne 0 ]]; then
    rm -f "$DB_FILE" "$DB_FILE.wal"
  fi
  rm -rf "$WORKDIR"
  rm -rf -- "$TEMP_DIR"
  exit "$status"
}
trap cleanup EXIT INT TERM HUP

###############################################################################
# Input and requirement validation
###############################################################################

[[ -f "$DUCKDB_BIN" ]] || { echo "DuckDB binary not found: $DUCKDB_BIN" >&2; exit 2; }
[[ -x "$DUCKDB_BIN" ]] || { echo "DuckDB binary is not executable: $DUCKDB_BIN" >&2; exit 2; }
command -v python3 >/dev/null 2>&1 || { echo "Python 3 not found" >&2; exit 2; }
[[ -x /usr/bin/time ]] || { echo "Required executable not found: /usr/bin/time" >&2; exit 2; }
[[ -d "$TNX_DIR" ]] || { echo "Missing TNX_DIR: $TNX_DIR" >&2; exit 2; }
[[ -f "$SQL_FILE" ]] || { echo "Missing SQL file: $SQL_FILE" >&2; exit 2; }
[[ "$THREADS" =~ ^[1-9][0-9]*$ ]] || { echo "THREADS must be a positive integer: $THREADS" >&2; exit 2; }
[[ "$LOCK_RETRY_COUNT" =~ ^[1-9][0-9]*$ ]] || { echo "LOCK_RETRY_COUNT must be a positive integer: $LOCK_RETRY_COUNT" >&2; exit 2; }
[[ "$LOCK_RETRY_SLEEP_SEC" =~ ^[0-9]+$ ]] || { echo "LOCK_RETRY_SLEEP_SEC must be a nonnegative integer: $LOCK_RETRY_SLEEP_SEC" >&2; exit 2; }

for table in "${REQUIRED_TABLES[@]}"; do
  [[ -f "$TNX_DIR/$table.parquet" ]] || { echo "Missing $table parquet in $TNX_DIR" >&2; exit 2; }
done

###############################################################################
# Execution staging
###############################################################################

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
    s, count = re.subn(pattern, lambda _: replacement, s, flags=re.MULTILINE)
    if count != 1:
        raise SystemExit(f"Expected exactly 1 {label} setting in SQL template, found {count}")


replace_one(r"^PRAGMA\s+threads\s*=.*;$", f"PRAGMA threads={threads};", "PRAGMA threads")
replace_one(r"^PRAGMA\s+memory_limit\s*=.*;$", f"PRAGMA memory_limit='{sql_quote(mem_limit)}';", "PRAGMA memory_limit")
replace_one(r"^PRAGMA\s+temp_directory\s*=.*;$", f"PRAGMA temp_directory='{sql_quote(temp_dir)}';", "PRAGMA temp_directory")
replace_one(r"^SET\s+VARIABLE\s+tnx_dir\s*=.*;$", f"SET VARIABLE tnx_dir = '{sql_quote(tnx_dir)}';", "SET VARIABLE tnx_dir")

p.write_text(s)
PY

###############################################################################
# Run-configuration logging
###############################################################################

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
} | tee -a "$LOG_FILE"

###############################################################################
# Processing
###############################################################################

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
  tee -a "$LOG_FILE" <"$RUN_OUTPUT"

  if [[ "$cmd_status" -eq 0 ]]; then
    break
  fi

  if grep -q 'Conflicting lock is held' "$RUN_OUTPUT" && [[ "$attempt" -lt "$LOCK_RETRY_COUNT" ]]; then
    echo "DuckDB database lock detected. Retry $attempt of $LOCK_RETRY_COUNT after ${LOCK_RETRY_SLEEP_SEC}s." | tee -a "$LOG_FILE" >&2
    sleep "$LOCK_RETRY_SLEEP_SEC"
    attempt=$((attempt + 1))
    continue
  fi

  echo "Duplicate check failed. See log: $LOG_FILE" | tee -a "$LOG_FILE" >&2
  exit 1
done

###############################################################################
# Final output placement
###############################################################################

if [[ ! -s "$DB_FILE" ]]; then
  echo "Duplicate check failed: output database was not produced: $DB_FILE" | tee -a "$LOG_FILE" >&2
  exit 1
fi

###############################################################################
# Final logging
###############################################################################

END_EPOCH="$(date +%s)"
{
  echo "END                    : $(date --iso-8601=seconds)"
  echo "ELAPSED_SEC            : $((END_EPOCH - START_EPOCH))"
  echo "FINAL_OUTPUT           : $DB_FILE"
  echo "STATUS                 : success"
} | tee -a "$LOG_FILE"

