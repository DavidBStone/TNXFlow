#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat >&2 <<'USAGE'
Usage: run_omop_data_quality_check.sh

Runs OHDSI DataQualityDashboard against the TriNetX final OMOP DuckDB file.

Defaults are self-contained under /mnt/dev/sda1:
  DB_FILE=/mnt/dev/sda1/OMOP/Trinetx_OMOP_final.duckdb
  DQD_OUTPUT_DIR=/mnt/dev/sda1/OMOP/DQD
  LOG_DIR=/mnt/dev/sda1/ETL_scripts/logs
  TEMP_BASE=/mnt/dev/nvme1n1p1/tmp_duckdb_dqd

Important overrides:
  ROOT_DIR, OMOP_DIR, DB_FILE, DQD_OUTPUT_DIR, LOG_DIR
  CDM_SCHEMA, VOCAB_SCHEMA, RESULTS_SCHEMA, RESULTS_TABLE
  DQD_THREADS, DUCKDB_THREADS, DUCKDB_MEMORY_LIMIT, DUCKDB_MAX_TEMP_SIZE, TEMP_BASE, TEMP_DIR
  KEEP_TEMP=1       keep the script-created temp directory after completion
  NUMACTL=1         run R with numactl --interleave=all when available
USAGE
  exit 2
}

if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
  usage
fi

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" >/dev/null 2>&1 && pwd)"
STAMP="$(date +%F_%H%M%S)"

ROOT_DIR="${ROOT_DIR:-/mnt/dev/sda1}"
OMOP_DIR="${OMOP_DIR:-$ROOT_DIR/OMOP}"
DB_FILE="${DB_FILE:-$OMOP_DIR/Trinetx_OMOP_final.duckdb}"
DQD_OUTPUT_DIR="${DQD_OUTPUT_DIR:-$OMOP_DIR/DQD}"
LOG_DIR="${LOG_DIR:-$SCRIPT_DIR/logs}"
R_SCRIPT="${R_SCRIPT:-$SCRIPT_DIR/omop_data_quality_check.R}"

CDM_SCHEMA="${CDM_SCHEMA:-cdm}"
VOCAB_SCHEMA="${VOCAB_SCHEMA:-vocab}"
RESULTS_SCHEMA="${RESULTS_SCHEMA:-dqd_results}"
RESULTS_TABLE="${RESULTS_TABLE:-dqdashboard_results}"

DQD_THREADS="${DQD_THREADS:-1}"
DUCKDB_THREADS="${DUCKDB_THREADS:-${THREADS:-48}}"
DUCKDB_MEMORY_LIMIT="${DUCKDB_MEMORY_LIMIT:-${MEM_LIMIT:-480GB}}"
DUCKDB_MAX_TEMP_SIZE="${DUCKDB_MAX_TEMP_SIZE:-${MAX_TEMP_SIZE:-3200GB}}"
TEMP_BASE="${TEMP_BASE:-/mnt/dev/nvme1n1p1/tmp_duckdb_dqd}"
NUMACTL="${NUMACTL:-1}"
KEEP_TEMP="${KEEP_TEMP:-0}"
RUN_ID="${RUN_ID:-dqd_${STAMP}_$$}"
LOG_FILE="${LOG_FILE:-$LOG_DIR/omop_data_quality_check_${STAMP}.log}"

if [[ -z "${TEMP_DIR:-}" ]]; then
  TEMP_DIR="$TEMP_BASE/${RUN_ID}"
  CLEAN_TEMP_DIR=1
else
  CLEAN_TEMP_DIR=0
fi

mkdir -p "$LOG_DIR" "$DQD_OUTPUT_DIR" "$TEMP_DIR"

cleanup() {
  local status=$?
  trap - EXIT INT TERM HUP
  if [[ "$CLEAN_TEMP_DIR" == "1" && "$KEEP_TEMP" != "1" ]]; then
    rm -rf "$TEMP_DIR"
  else
    printf 'Keeping DQD temp directory: %s\n' "$TEMP_DIR" >>"$LOG_FILE"
  fi
  exit "$status"
}
trap cleanup EXIT INT TERM HUP

log() {
  local ts
  ts="$(date --iso-8601=seconds)"
  printf '[%s] %s\n' "$ts" "$*" | tee -a "$LOG_FILE"
}

[[ -f "$DB_FILE" ]] || { echo "Missing DB_FILE: $DB_FILE" >&2; exit 2; }
[[ -f "$R_SCRIPT" ]] || { echo "Missing R_SCRIPT: $R_SCRIPT" >&2; exit 2; }

export ROOT_DIR OMOP_DIR DB_FILE DQD_OUTPUT_DIR LOG_DIR SCRIPT_DIR
export CDM_SCHEMA VOCAB_SCHEMA RESULTS_SCHEMA RESULTS_TABLE
export DQD_THREADS DUCKDB_THREADS DUCKDB_MEMORY_LIMIT DUCKDB_MAX_TEMP_SIZE TEMP_BASE TEMP_DIR KEEP_TEMP RUN_ID
export DQD_JSON_FILE="${DQD_JSON_FILE:-$DQD_OUTPUT_DIR/dqd_results_${RUN_ID}.json}"
export DQD_CSV_FILE="${DQD_CSV_FILE:-$DQD_OUTPUT_DIR/dqd_results_${RUN_ID}.csv}"
export DUCKDB_EXTENSION_DIR="${DUCKDB_EXTENSION_DIR:-$DQD_OUTPUT_DIR/duckdb_extensions}"

cmd=(Rscript --vanilla "$R_SCRIPT")
if [[ "$NUMACTL" == "1" ]] && command -v numactl >/dev/null 2>&1; then
  cmd=(numactl --interleave=all "${cmd[@]}")
fi

log "db_file=$DB_FILE"
log "output_dir=$DQD_OUTPUT_DIR"
log "log_file=$LOG_FILE"
log "dqd_threads=$DQD_THREADS duckdb_threads=$DUCKDB_THREADS memory_limit=$DUCKDB_MEMORY_LIMIT temp_dir=$TEMP_DIR"
log "results_schema=$RESULTS_SCHEMA results_table=$RESULTS_TABLE"
log "command=${cmd[*]}"

"${cmd[@]}" >>"$LOG_FILE" 2>&1
log "DQD run finished"
