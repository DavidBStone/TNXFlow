#!/usr/bin/env bash
set -euo pipefail

###############################################################################
# Initialization
###############################################################################

# Detects duplicate TriNetX encounters and counts linked clinical records.
[[ $# -eq 0 ]] || { echo "This wrapper accepts no command-line arguments; run it through Nextflow." >&2; exit 2; }

NUMACTL_BIN="${NUMACTL_BIN:?Set NUMACTL_BIN through Nextflow}"
NUMA_NODES="${NUMA_NODES?Set NUMA_NODES through Nextflow}"
NUMACTL="${NUMACTL:?Set NUMACTL through Nextflow}"
MAX_TEMP_SIZE="${MAX_TEMP_SIZE:?Set MAX_TEMP_SIZE through Nextflow}"
PYTHON_BIN="${PYTHON_BIN:?Set PYTHON_BIN through Nextflow}"
TIME_BIN="${TIME_BIN:?Set TIME_BIN through Nextflow}"

RENDERER_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
TNX_DIR="${TNX_DIR:?Set TNX_DIR through Nextflow}"
THREADS="${THREADS:?Set THREADS through Nextflow}"
MEM_LIMIT="${MEM_LIMIT:?Set MEM_LIMIT through Nextflow}"
TEMP_BASE="${TEMP_BASE:?Set TEMP_BASE through Nextflow}"
DUCKDB_BIN="${DUCKDB_BIN:?Set DUCKDB_BIN through Nextflow}"
SQL_FILE="${SQL_FILE:?Set SQL_FILE through Nextflow}"
DB_FILE="$TNX_DIR/trinetx_duplicate_check.duckdb"
SUMMARY_CSV="$TNX_DIR/trinetx_duplicate_summary.csv"
LOG_DIR="${LOG_DIR:?Set LOG_DIR through Nextflow}"
LOCK_RETRY_COUNT="${LOCK_RETRY_COUNT:?Set LOCK_RETRY_COUNT through Nextflow}"
LOCK_RETRY_SLEEP_SEC="${LOCK_RETRY_SLEEP_SEC:?Set LOCK_RETRY_SLEEP_SEC through Nextflow}"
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
    rm -f "$DB_FILE" "$DB_FILE.wal" "$SUMMARY_CSV"
  fi
  rm -rf "$WORKDIR"
  rm -rf -- "$TEMP_DIR"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP

###############################################################################
# Input and requirement validation
###############################################################################

[[ -f "$DUCKDB_BIN" ]] || { echo "DuckDB binary not found: $DUCKDB_BIN" >&2; exit 2; }
[[ -x "$DUCKDB_BIN" ]] || { echo "DuckDB binary is not executable: $DUCKDB_BIN" >&2; exit 2; }
command -v "$PYTHON_BIN" >/dev/null 2>&1 || { echo "Python 3 not found" >&2; exit 2; }
"$PYTHON_BIN" -c 'import sys; raise SystemExit(sys.version_info < (3, 10))' || { echo "Python 3.10 or newer is required: $("$PYTHON_BIN" --version 2>&1)" >&2; exit 2; }
[[ -f "$RENDERER_ROOT/etl_sql_renderer/__main__.py" ]] || { echo "SQL renderer package not found beneath: $RENDERER_ROOT" >&2; exit 2; }
[[ -x "$TIME_BIN" ]] || { echo "Required executable not found: $TIME_BIN" >&2; exit 2; }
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

render_phase() {
  local phase=$1
  shift
  PYTHONPATH="$RENDERER_ROOT${PYTHONPATH:+:$PYTHONPATH}" \
    "$PYTHON_BIN" -m etl_sql_renderer duplicate-check \
    --template "$SQL_FILE" --output "$RENDERED_SQL" --phase "$phase" \
    --threads "$THREADS" --memory-limit "$MEM_LIMIT" \
    --max-temp-size "$MAX_TEMP_SIZE" --temp-dir "$TEMP_DIR" \
    --tnx-dir "$TNX_DIR" --summary-csv "$SUMMARY_CSV" "$@"
}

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
  echo "SUMMARY_CSV            : $SUMMARY_CSV"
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

run_phase() {
  local phase=$1 attempt=1 cmd_status
  local -a duckdb_cmd=("$DUCKDB_BIN" "$DB_FILE" -f "$RENDERED_SQL")
  if [[ "$NUMACTL" == "1" ]]; then
    duckdb_cmd=("$NUMACTL_BIN" "--interleave=$NUMA_NODES" "${duckdb_cmd[@]}")
  fi
  while true; do
  : > "$RUN_OUTPUT"
  echo "Launching $phase attempt $attempt..." | tee -a "$LOG_FILE"

  set +e
  "$TIME_BIN" -f 'elapsed_sec=%e cpu_pct=%P max_rss_kb=%M' \
    "${duckdb_cmd[@]}" </dev/null >"$RUN_OUTPUT" 2>&1
  cmd_status=$?
  set -e

  echo "DuckDB $phase attempt $attempt exit_code=$cmd_status" | tee -a "$LOG_FILE"
  tee -a "$LOG_FILE" <"$RUN_OUTPUT"

  if [[ "$cmd_status" -eq 0 ]]; then
    return 0
  fi

  if grep -q 'Conflicting lock is held' "$RUN_OUTPUT" && [[ "$attempt" -lt "$LOCK_RETRY_COUNT" ]]; then
    echo "DuckDB database lock detected. Retry $attempt of $LOCK_RETRY_COUNT after ${LOCK_RETRY_SLEEP_SEC}s." | tee -a "$LOG_FILE" >&2
    sleep "$LOCK_RETRY_SLEEP_SEC"
    attempt=$((attempt + 1))
    continue
  fi

  echo "Duplicate check $phase failed. See log: $LOG_FILE" | tee -a "$LOG_FILE" >&2
  return 1
  done
}

render_phase detect
run_phase detect
TYPE_3_GROUP_COUNT="$("$DUCKDB_BIN" -readonly "$DB_FILE" -noheader -csv -c \
  'SELECT COUNT(*) FROM dupcheck.type_3_duplicate_groups' </dev/null)"
[[ "$TYPE_3_GROUP_COUNT" =~ ^[0-9]+$ ]] || { echo "Invalid Type 3 count: $TYPE_3_GROUP_COUNT" >&2; exit 1; }
log_patient_joins=()
if (( TYPE_3_GROUP_COUNT > 0 )); then log_patient_joins=(--patient-aware); fi
echo "Type 3 groups: $TYPE_3_GROUP_COUNT" | tee -a "$LOG_FILE"
render_phase counts "${log_patient_joins[@]}"
rm -f "$SUMMARY_CSV"
run_phase counts

###############################################################################
# Final output placement
###############################################################################

if [[ ! -s "$DB_FILE" || ! -s "$SUMMARY_CSV" ]]; then
  echo "Duplicate check failed: expected nonempty outputs: $DB_FILE and $SUMMARY_CSV" | tee -a "$LOG_FILE" >&2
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
  echo "SUMMARY_CSV            : $SUMMARY_CSV"
  echo "STATUS                 : success"
} | tee -a "$LOG_FILE"
