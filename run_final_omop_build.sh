#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat >&2 <<'USAGE'
Usage: run_final_omop_build.sh

Builds a final OMOP/HADES/DQD-ready DuckDB database from cdm_build.duckdb.

Defaults are self-contained under /mnt/dev/sda1:
  RAW_DIR=/mnt/dev/sda1/Trinetx_2025
  OMOP_DIR=/mnt/dev/sda1/OMOP
  SRC_DB=/mnt/dev/sda1/OMOP/cdm_build.duckdb
  VOCAB_DIR=/mnt/dev/sda1/OMOP/omop_vocab/vocab
  OUT_DB=/mnt/dev/sda1/OMOP/Trinetx_OMOP_final.duckdb
  LOG_DIR=/mnt/dev/sda1/ETL_scripts/logs

Important overrides:
  DUCKDB_BIN, SQL_FILE, ROOT_DIR, RAW_DIR, OMOP_DIR, SRC_DB, VOCAB_DIR, OUT_DB
  THREADS, MEM_LIMIT, TEMP_BASE, TEMP_DIR, MAX_TEMP_SIZE, WORK_DB, INSTALL_DB, LOG_DIR
  OVERWRITE_FINAL=1       allow replacing OUT_DB
  BACKUP_EXISTING=1       rename existing OUT_DB to timestamped backup before replace
  KEEP_WORKDIR=1          keep rendered SQL and DuckDB temp directory
  NUMACTL=1               run DuckDB with numactl --interleave=all when available
USAGE
  exit 2
}

if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
  usage
fi

# Algorithm implementation guidance 1: keep all paths centralized.
# Change ROOT_DIR and the defaults below, not the logical SQL.
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" >/dev/null 2>&1 && pwd)"
STAMP="$(date +%F_%H%M%S)"
ROOT_DIR="${ROOT_DIR:-/mnt/dev/sda1}"
RAW_DIR="${RAW_DIR:-$ROOT_DIR/Trinetx_2025}"
OMOP_DIR="${OMOP_DIR:-$ROOT_DIR/OMOP}"
SRC_DB="${SRC_DB:-$OMOP_DIR/cdm_build.duckdb}"
VOCAB_DIR="${VOCAB_DIR:-$OMOP_DIR/omop_vocab/vocab}"
OUT_DB="${OUT_DB:-$OMOP_DIR/Trinetx_OMOP_final.duckdb}"
SQL_FILE="${SQL_FILE:-$SCRIPT_DIR/final_omop_build.sql}"
LOG_DIR="${LOG_DIR:-$SCRIPT_DIR/logs}"
DUCKDB_BIN="${DUCKDB_BIN:-/home/davidbstone_admin/.duckdb/cli/1.4.4/duckdb}"

# Algorithm runtime design 2: high but bounded DuckDB resources. DuckDB spills
# and the temporary work database both live on NVMe; the completed database is
# installed into OMOP_DIR only after DuckDB succeeds.
THREADS="${THREADS:-48}"
MEM_LIMIT="${MEM_LIMIT:-480GB}"
MAX_TEMP_SIZE="${MAX_TEMP_SIZE:-3200GB}"
TEMP_BASE="${TEMP_BASE:-/mnt/dev/nvme1n1p1/tmp_duckdb_final_omop_build}"
if [[ -z "${TEMP_DIR:-}" ]]; then
  TEMP_DIR="$TEMP_BASE/final_omop_${STAMP}_$$"
  CLEAN_TEMP_DIR=1
else
  CLEAN_TEMP_DIR=0
fi

OVERWRITE_FINAL="${OVERWRITE_FINAL:-0}"
BACKUP_EXISTING="${BACKUP_EXISTING:-1}"
KEEP_WORKDIR="${KEEP_WORKDIR:-0}"
NUMACTL="${NUMACTL:-1}"
RUN_ID="${RUN_ID:-final_omop_${STAMP}_$$}"
LOG_FILE="${LOG_FILE:-$LOG_DIR/final_omop_build_${STAMP}.log}"

mkdir -p "$LOG_DIR" "$OMOP_DIR" "$TEMP_DIR"
WORKDIR="${WORKDIR:-$(mktemp -d "${LOG_DIR:-/tmp}/.tmp_final_omop_XXXXXXXX" 2>/dev/null || mktemp -d "/tmp/.tmp_final_omop_XXXXXXXX")}"
RENDERED_SQL="$WORKDIR/final_omop_build.rendered.sql"
WORK_DB="${WORK_DB:-$TEMP_DIR/Trinetx_OMOP_final.${STAMP}.$$.duckdb.tmp}"
INSTALL_DB="${INSTALL_DB:-$OMOP_DIR/.Trinetx_OMOP_final.${STAMP}.$$.installing}"

log() {
  local ts
  ts="$(date --iso-8601=seconds)"
  printf '[%s] %s\n' "$ts" "$*" | tee -a "$LOG_FILE"
}

bytes_to_gb() {
  awk -v bytes="${1:-0}" 'BEGIN { printf "%.3f", bytes / 1024 / 1024 / 1024 }'
}

file_bytes() {
  local path=$1
  if [[ -f "$path" ]]; then
    stat -c '%s' "$path"
  else
    echo 0
  fi
}

cleanup() {
  local status=$?
  trap - EXIT INT TERM HUP

  if [[ "$status" -ne 0 ]]; then
    printf 'Keeping failed work DB for inspection: %s\n' "$WORK_DB" >&2
  fi

  if [[ "$status" -eq 0 && "$KEEP_WORKDIR" != "1" ]]; then
    rm -rf "$WORKDIR"
  else
    printf 'Keeping workdir for inspection: %s\n' "$WORKDIR" >&2
  fi

  if [[ "$CLEAN_TEMP_DIR" == "1" && "$status" -eq 0 && "$KEEP_WORKDIR" != "1" ]]; then
    rm -rf "$TEMP_DIR"
  else
    printf 'Keeping DuckDB temp directory for inspection: %s\n' "$TEMP_DIR" >&2
  fi

  exit "$status"
}
trap cleanup EXIT INT TERM HUP

sql_quote() {
  python3 - "$1" <<'PY'
import sys
print(sys.argv[1].replace("'", "''"))
PY
}

render_sql() {
  # Algorithm implementation guidance 1.1: wrapper renders environment paths
  # into the SQL template. This keeps the SQL readable while avoiding shell
  # interpolation inside the database session.
  python3 - "$SQL_FILE" "$RENDERED_SQL" \
    "$SRC_DB" "$RAW_DIR" "$VOCAB_DIR" "$OUT_DB" "$RUN_ID" \
    "$THREADS" "$MEM_LIMIT" "$TEMP_DIR" "$MAX_TEMP_SIZE" <<'PY'
from pathlib import Path
import sys

template, output, src_db, raw_dir, vocab_dir, out_db, run_id, threads, mem_limit, temp_dir, max_temp_size = sys.argv[1:]

def sql_quote(value: str) -> str:
    return value.replace("'", "''")

text = Path(template).read_text()
replacements = {
    "__SRC_DB__": sql_quote(src_db),
    "__RAW_DIR__": sql_quote(raw_dir),
    "__VOCAB_DIR__": sql_quote(vocab_dir),
    "__OUT_DB__": sql_quote(out_db),
    "__RUN_ID__": sql_quote(run_id),
}
for old, new in replacements.items():
    text = text.replace(old, new)

lines = []
for line in text.splitlines():
    if line.startswith("PRAGMA threads = "):
        line = f"PRAGMA threads = {int(threads)};"
    elif line.startswith("PRAGMA memory_limit = "):
        line = f"PRAGMA memory_limit = '{sql_quote(mem_limit)}';"
    elif line.startswith("PRAGMA temp_directory = "):
        line = f"PRAGMA temp_directory = '{sql_quote(temp_dir)}';"
    elif line.startswith("SET max_temp_directory_size = "):
        line = f"SET max_temp_directory_size = '{sql_quote(max_temp_size)}';"
    lines.append(line)

Path(output).write_text("\n".join(lines) + "\n")
PY
}

require_path() {
  local label=$1
  local path=$2
  local kind=$3
  case "$kind" in
    file)
      [[ -f "$path" ]] || { echo "Missing $label: $path" >&2; exit 2; }
      ;;
    dir)
      [[ -d "$path" ]] || { echo "Missing $label: $path" >&2; exit 2; }
      ;;
    *)
      echo "Internal error: unknown path kind '$kind'" >&2
      exit 2
      ;;
  esac
}

append_final_meta_tables() {
  local db_file=$1
  local summary_lines table_count_lines

  if [[ ! -f "$db_file" ]]; then
    return 0
  fi

  summary_lines="$(
    "$DUCKDB_BIN" -readonly "$db_file" -cmd ".mode list" -cmd ".headers off" -c "
      SELECT
        metric || '=' || COALESCE(value, '')
      FROM meta.final_build_summary
      ORDER BY
        CASE metric
          WHEN 'run_id' THEN 1
          WHEN 'script_version' THEN 2
          WHEN 'source_database' THEN 3
          WHEN 'output_database' THEN 4
          ELSE 20
        END,
        metric;
    " 2>/dev/null || true
  )"

  if [[ -n "$summary_lines" ]]; then
    log "Final build summary from meta.final_build_summary:"
    while IFS= read -r line; do
      log "FINAL_SUMMARY $line"
    done <<< "$summary_lines"
  fi

  table_count_lines="$(
    "$DUCKDB_BIN" -readonly "$db_file" -cmd ".mode list" -cmd ".headers off" -c "
      SELECT
        rpad(table_schema, 6, ' ') || '  ' ||
        rpad(table_name, 32, ' ') || '  ' ||
        lpad(CAST(row_count AS VARCHAR), 16, ' ')
      FROM meta.table_counts
      ORDER BY table_group, table_schema, table_name;
    " 2>/dev/null || true
  )"

  if [[ -n "$table_count_lines" ]]; then
    log "Final table counts from meta.table_counts:"
    log "TABLE_COUNTS schema  table                                    row_count"
    log "TABLE_COUNTS ------  --------------------------------  ----------------"
    while IFS= read -r line; do
      log "TABLE_COUNTS $line"
    done <<< "$table_count_lines"
  fi
}

mkdir -p "$WORKDIR"
: > "$LOG_FILE"

require_path "DuckDB binary" "$DUCKDB_BIN" file
[[ -x "$DUCKDB_BIN" ]] || { echo "DuckDB binary is not executable: $DUCKDB_BIN" >&2; exit 2; }
require_path "SQL file" "$SQL_FILE" file
require_path "source cdm_build database" "$SRC_DB" file
require_path "raw TriNetX directory" "$RAW_DIR" dir
require_path "vocabulary directory" "$VOCAB_DIR" dir
require_path "patient_cohort.csv" "$RAW_DIR/patient_cohort.csv" file
require_path "readme.txt" "$RAW_DIR/readme.txt" file
require_path "cohort_details.csv" "$RAW_DIR/cohort_details.csv" file
require_path "dataset_details.csv" "$RAW_DIR/dataset_details.csv" file
require_path "manifest.csv" "$RAW_DIR/manifest.csv" file
require_path "CONCEPT.csv" "$VOCAB_DIR/CONCEPT.csv" file
require_path "CONCEPT_CPT4.csv" "$VOCAB_DIR/CONCEPT_CPT4.csv" file

if [[ "$SRC_DB" == "$OUT_DB" || "$SRC_DB" == "$WORK_DB" ]]; then
  echo "Refusing to use the source cdm_build database as an output target." >&2
  exit 2
fi

if [[ -e "$OUT_DB" && "$OVERWRITE_FINAL" != "1" ]]; then
  echo "Output database already exists: $OUT_DB" >&2
  echo "Set OVERWRITE_FINAL=1 to replace it." >&2
  exit 2
fi

if [[ -e "$WORK_DB" ]]; then
  echo "Temporary work database already exists: $WORK_DB" >&2
  exit 2
fi

if [[ -e "$INSTALL_DB" || -e "${INSTALL_DB}.wal" ]]; then
  echo "Temporary install database already exists: $INSTALL_DB" >&2
  exit 2
fi

render_sql

log "Starting final OMOP packaging"
log "source_db=$SRC_DB"
log "raw_dir=$RAW_DIR"
log "vocab_dir=$VOCAB_DIR"
log "work_db=$WORK_DB"
log "install_db=$INSTALL_DB"
log "out_db=$OUT_DB"
log "threads=$THREADS mem_limit=$MEM_LIMIT temp_dir=$TEMP_DIR max_temp_size=$MAX_TEMP_SIZE"

# Algorithm safety guidance 2: build into a temporary database and rename into
# place only after the SQL succeeds.
start_epoch="$(date +%s)"
duckdb_cmd=("$DUCKDB_BIN" "$WORK_DB" -bail -f "$RENDERED_SQL")
if [[ "$NUMACTL" == "1" ]] && command -v numactl >/dev/null 2>&1; then
  duckdb_cmd=(numactl --interleave=all "${duckdb_cmd[@]}")
fi

if "${duckdb_cmd[@]}" >>"$LOG_FILE" 2>&1; then
  now_epoch="$(date +%s)"
  elapsed=$(( now_epoch - start_epoch ))
  log "DuckDB execution completed elapsed_seconds=$elapsed work_db_gb=$(bytes_to_gb "$(file_bytes "$WORK_DB")")"
else
  now_epoch="$(date +%s)"
  elapsed=$(( now_epoch - start_epoch ))
  log "ERROR: DuckDB execution failed elapsed_seconds=$elapsed work_db_gb=$(bytes_to_gb "$(file_bytes "$WORK_DB")"); see $LOG_FILE"
  exit 1
fi

log "Copying completed work DB from NVMe to output staging path"
cp --reflink=auto "$WORK_DB" "$INSTALL_DB"
[[ -e "${WORK_DB}.wal" ]] && cp --reflink=auto "${WORK_DB}.wal" "${INSTALL_DB}.wal"

if [[ -e "$OUT_DB" ]]; then
  if [[ "$BACKUP_EXISTING" == "1" ]]; then
    backup="${OUT_DB}.bak_${STAMP}"
    mv "$OUT_DB" "$backup"
    [[ -e "${OUT_DB}.wal" ]] && mv "${OUT_DB}.wal" "${backup}.wal"
    log "Moved existing output DB to $backup"
  else
    rm -f "$OUT_DB" "${OUT_DB}.wal"
    log "Removed existing output DB before replacement"
  fi
fi

mv "$INSTALL_DB" "$OUT_DB"
[[ -e "${INSTALL_DB}.wal" ]] && mv "${INSTALL_DB}.wal" "${OUT_DB}.wal"

final_bytes="$(file_bytes "$OUT_DB")"
now_epoch="$(date +%s)"
log "Finished final OMOP packaging"
log "elapsed_seconds=$(( now_epoch - start_epoch ))"
log "output_db=$OUT_DB"
log "output_db_gb=$(bytes_to_gb "$final_bytes")"
append_final_meta_tables "$OUT_DB"
