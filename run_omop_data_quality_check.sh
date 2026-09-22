#!/usr/bin/env bash
set -euo pipefail

###############################################################################
# Initialization
###############################################################################

# Runs OHDSI DataQualityDashboard against the final OMOP database.
[[ $# -eq 0 ]] || { echo "This wrapper accepts no command-line arguments; run it through Nextflow." >&2; exit 2; }

NUMACTL_BIN="${NUMACTL_BIN:?Set NUMACTL_BIN through Nextflow}"
NUMA_NODES="${NUMA_NODES?Set NUMA_NODES through Nextflow}"
RSCRIPT_BIN="${RSCRIPT_BIN:?Set RSCRIPT_BIN through Nextflow}"

STAMP="$(date +%F_%H%M%S)"

OMOP_DIR="${OMOP_DIR:?Set OMOP_DIR through Nextflow}"
DB_FILE="$OMOP_DIR/Trinetx_OMOP_final.duckdb"
DQD_OUTPUT_DIR="${DQD_OUTPUT_DIR:?Set DQD_OUTPUT_DIR through Nextflow}"
LOG_DIR="${LOG_DIR:?Set LOG_DIR through Nextflow}"
R_SCRIPT="${R_SCRIPT:?Set R_SCRIPT through Nextflow}"

CDM_SCHEMA="${CDM_SCHEMA:-cdm}"
VOCAB_SCHEMA="${VOCAB_SCHEMA:-vocab}"
RESULTS_SCHEMA="${RESULTS_SCHEMA:-dqd_results}"
RESULTS_TABLE="${RESULTS_TABLE:-dqdashboard_results}"

DQD_THREADS="${DQD_THREADS:?Set DQD_THREADS through Nextflow}"
DUCKDB_THREADS="${DUCKDB_THREADS:?Set DUCKDB_THREADS through Nextflow}"
DUCKDB_MEMORY_LIMIT="${DUCKDB_MEMORY_LIMIT:?Set DUCKDB_MEMORY_LIMIT through Nextflow}"
DUCKDB_MAX_TEMP_SIZE="${DUCKDB_MAX_TEMP_SIZE:?Set DUCKDB_MAX_TEMP_SIZE through Nextflow}"
TEMP_BASE="${TEMP_BASE:?Set TEMP_BASE through Nextflow}"
NUMACTL="${NUMACTL:?Set NUMACTL through Nextflow}"
KEEP_TEMP="${KEEP_TEMP:?Set KEEP_TEMP through Nextflow}"
RUN_ID="${RUN_ID:-dqd_${STAMP}_$$}"
LOG_FILE="$LOG_DIR/omop_data_quality_check_${STAMP}.log"
DQD_JSON_FILE="$DQD_OUTPUT_DIR/dqd_results_${RUN_ID}.json"
DQD_CSV_FILE="$DQD_OUTPUT_DIR/dqd_results_${RUN_ID}.csv"
DUCKDB_EXTENSION_DIR="$DQD_OUTPUT_DIR/duckdb_extensions"

###############################################################################
# Working directories and cleanup
###############################################################################

TEMP_DIR="$TEMP_BASE/${RUN_ID}"

rm -f -- "$DQD_JSON_FILE" "$DQD_CSV_FILE"
mkdir -p "$LOG_DIR" "$DQD_OUTPUT_DIR" "$TEMP_DIR"

cleanup() {
  local status=$?
  trap - EXIT INT TERM HUP
  if [[ "$KEEP_TEMP" != "1" ]]; then
    rm -rf -- "$TEMP_DIR" || true
  else
    printf 'Keeping DQD temp directory: %s\n' "$TEMP_DIR" >>"$LOG_FILE" || true
  fi
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP

log() {
  local ts
  ts="$(date --iso-8601=seconds)"
  printf '[%s] %s\n' "$ts" "$*" | tee -a "$LOG_FILE"
}

###############################################################################
# Input and requirement validation
###############################################################################

command -v "$RSCRIPT_BIN" >/dev/null 2>&1 || { echo "Rscript not found" >&2; exit 2; }
[[ -f "$DB_FILE" ]] || { echo "Missing DB_FILE: $DB_FILE" >&2; exit 2; }
[[ -f "$R_SCRIPT" ]] || { echo "Missing R_SCRIPT: $R_SCRIPT" >&2; exit 2; }

###############################################################################
# Execution staging
###############################################################################

export DB_FILE DQD_OUTPUT_DIR LOG_DIR
export CDM_SCHEMA VOCAB_SCHEMA RESULTS_SCHEMA RESULTS_TABLE
export DQD_THREADS DUCKDB_THREADS DUCKDB_MEMORY_LIMIT DUCKDB_MAX_TEMP_SIZE TEMP_DIR KEEP_TEMP RUN_ID
export DQD_JSON_FILE DQD_CSV_FILE
export DUCKDB_EXTENSION_DIR
export TMPDIR="$TEMP_DIR"

cmd=("$RSCRIPT_BIN" --vanilla "$R_SCRIPT")
if [[ "$NUMACTL" == "1" ]]; then
  cmd=("$NUMACTL_BIN" "--interleave=$NUMA_NODES" "${cmd[@]}")
fi

###############################################################################
# Run-configuration logging
###############################################################################

log "db_file=$DB_FILE"
log "output_dir=$DQD_OUTPUT_DIR"
log "log_file=$LOG_FILE"
log "dqd_threads=$DQD_THREADS duckdb_threads=$DUCKDB_THREADS memory_limit=$DUCKDB_MEMORY_LIMIT temp_dir=$TEMP_DIR"
log "results_schema=$RESULTS_SCHEMA results_table=$RESULTS_TABLE"
log "command=${cmd[*]}"

###############################################################################
# Processing
###############################################################################

# R handles result creation, database import, validation, and final reporting.
"${cmd[@]}" >>"$LOG_FILE" 2>&1
log "DQD run finished"

# The EXIT trap handles final cleanup.
