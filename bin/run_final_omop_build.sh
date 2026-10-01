#!/usr/bin/env bash
set -euo pipefail

###############################################################################
# Initialization
###############################################################################

# Packages the CDM build as a standalone final OMOP DuckDB database.
[[ $# -eq 0 ]] || { echo "This wrapper accepts no command-line arguments; run it through Nextflow." >&2; exit 2; }

NUMACTL_BIN="${NUMACTL_BIN:?Set NUMACTL_BIN through Nextflow}"
NUMA_NODES="${NUMA_NODES?Set NUMA_NODES through Nextflow}"
PYTHON_BIN="${PYTHON_BIN:?Set PYTHON_BIN through Nextflow}"

RENDERER_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
STAMP="$(date +%F_%H%M%S)"
START_EPOCH="$(date +%s)"
RAW_DIR="${RAW_DIR:?Set RAW_DIR through Nextflow}"
OMOP_DIR="${OMOP_DIR:?Set OMOP_DIR through Nextflow}"
SRC_DB="$OMOP_DIR/cdm_build.duckdb"
VOCAB_DIR="${VOCAB_DIR:?Set VOCAB_DIR through Nextflow}"
OUT_DB="$OMOP_DIR/Trinetx_OMOP_final.duckdb"
SQL_FILE="${SQL_FILE:?Set SQL_FILE through Nextflow}"
LOG_DIR="${LOG_DIR:?Set LOG_DIR through Nextflow}"
DUCKDB_BIN="${DUCKDB_BIN:?Set DUCKDB_BIN through Nextflow}"

THREADS="${THREADS:?Set THREADS through Nextflow}"
MEM_LIMIT="${MEM_LIMIT:?Set MEM_LIMIT through Nextflow}"
MAX_TEMP_SIZE="${MAX_TEMP_SIZE:?Set MAX_TEMP_SIZE through Nextflow}"
TEMP_BASE="${TEMP_BASE:?Set TEMP_BASE through Nextflow}"
TEMP_DIR="$TEMP_BASE/final_omop_${STAMP}_$$"

NUMACTL="${NUMACTL:?Set NUMACTL through Nextflow}"
RUN_ID="${RUN_ID:-final_omop_${STAMP}_$$}"
CDM_POLICIES_JSON="${CDM_POLICIES_JSON:?Set CDM_POLICIES_JSON through Nextflow}"
COHORT_CONFIG_JSON="${COHORT_CONFIG_JSON:?Set COHORT_CONFIG_JSON through Nextflow}"
LOG_FILE="$LOG_DIR/final_omop_build_${STAMP}.log"

###############################################################################
# Working directories and cleanup
###############################################################################

mkdir -p "$LOG_DIR" "$OMOP_DIR" "$TEMP_DIR"
WORKDIR="$(mktemp -d "$TEMP_DIR/.tmp_final_omop_XXXXXXXX")"
RENDERED_SQL="$WORKDIR/final_omop_build.rendered.sql"
DUCKDB_TEMP_DIR="$TEMP_DIR/$(basename "$WORKDIR")_spill"
WORK_DB="$TEMP_DIR/Trinetx_OMOP_final.${STAMP}.$$.duckdb.tmp"
INSTALL_DB="$OMOP_DIR/.Trinetx_OMOP_final.${STAMP}.$$.installing"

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
    log "final_omop_build failed (exit_code=$status)" || true
  fi
  rm -f "$RENDERED_SQL" "$WORK_DB" "${WORK_DB}.wal" "$INSTALL_DB" "${INSTALL_DB}.wal" || true
  rm -rf "$DUCKDB_TEMP_DIR" || true
  rmdir "$WORKDIR" 2>/dev/null || true
  rmdir "$TEMP_DIR" 2>/dev/null || true
  exit "$status"
}

# Protect source/final databases before registering destructive cleanup.
for path in "$WORK_DB" "$INSTALL_DB"; do
  if [[ "$path" == "$SRC_DB" || "$path" == "$OUT_DB" ]]; then
    echo "Work/install databases must differ from source and final databases." >&2
    exit 2
  fi
done
[[ "$WORK_DB" != "$INSTALL_DB" ]] || { echo "WORK_DB must differ from INSTALL_DB" >&2; exit 2; }
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP

rm -f "$RENDERED_SQL" "$WORK_DB" "${WORK_DB}.wal" "$INSTALL_DB" "${INSTALL_DB}.wal"
rm -rf "$DUCKDB_TEMP_DIR"
mkdir -p "$WORKDIR" "$DUCKDB_TEMP_DIR"
: > "$LOG_FILE"

###############################################################################
# Input and requirement validation
###############################################################################

[[ -x "$DUCKDB_BIN" ]] || { echo "DuckDB binary is missing or not executable: $DUCKDB_BIN" >&2; exit 2; }
command -v "$PYTHON_BIN" >/dev/null 2>&1 || { echo "Python 3 not found" >&2; exit 2; }
"$PYTHON_BIN" -c 'import sys; raise SystemExit(sys.version_info < (3, 10))' || { echo "Python 3.10 or newer is required: $("$PYTHON_BIN" --version 2>&1)" >&2; exit 2; }
[[ -f "$RENDERER_ROOT/etl_sql_renderer/__main__.py" ]] || { echo "SQL renderer package not found beneath: $RENDERER_ROOT" >&2; exit 2; }
[[ "$THREADS" =~ ^[1-9][0-9]*$ ]] || { echo "THREADS must be a positive integer" >&2; exit 2; }
for path in "$RAW_DIR" "$VOCAB_DIR"; do
  [[ -d "$path" ]] || { echo "Missing input directory: $path" >&2; exit 2; }
done
for path in \
  "$SQL_FILE" "$SRC_DB" \
  "$RAW_DIR/patient_cohort.csv" "$RAW_DIR/readme.txt" \
  "$RAW_DIR/cohort_details.csv" "$RAW_DIR/dataset_details.csv" "$RAW_DIR/manifest.csv" \
  "$VOCAB_DIR/CONCEPT.csv" "$VOCAB_DIR/CONCEPT_CPT4.csv"
do
  [[ -f "$path" ]] || { echo "Missing input file: $path" >&2; exit 2; }
done

if [[ "$SRC_DB" == "$OUT_DB" ]]; then
  echo "Refusing to use the source cdm_build database as an output target." >&2
  exit 2
fi

###############################################################################
# Execution staging
###############################################################################

PYTHONPATH="$RENDERER_ROOT${PYTHONPATH:+:$PYTHONPATH}" \
  "$PYTHON_BIN" -m etl_sql_renderer final-omop-build \
  --template "$SQL_FILE" \
  --cdm-policies-json "$CDM_POLICIES_JSON" \
  --cohort-config-json "$COHORT_CONFIG_JSON" \
  --output "$RENDERED_SQL" \
  --source-db "$SRC_DB" \
  --raw-dir "$RAW_DIR" \
  --vocab-dir "$VOCAB_DIR" \
  --output-db "$OUT_DB" \
  --run-id "$RUN_ID" \
  --threads "$THREADS" \
  --memory-limit "$MEM_LIMIT" \
  --temp-dir "$DUCKDB_TEMP_DIR" \
  --max-temp-size "$MAX_TEMP_SIZE"

duckdb_cmd=("$DUCKDB_BIN" "$WORK_DB" -bail -f "$RENDERED_SQL")
if [[ "$NUMACTL" == "1" ]]; then
  duckdb_cmd=("$NUMACTL_BIN" "--interleave=$NUMA_NODES" "${duckdb_cmd[@]}")
fi

###############################################################################
# Run-configuration logging
###############################################################################

log "Starting final OMOP packaging"
log "run_id=$RUN_ID"
log "sql_file=$SQL_FILE"
log "log_file=$LOG_FILE"
log "workdir=$WORKDIR"
log "numactl=$NUMACTL"
log "source_db=$SRC_DB"
log "raw_dir=$RAW_DIR"
log "vocab_dir=$VOCAB_DIR"
log "work_db=$WORK_DB"
log "install_db=$INSTALL_DB"
log "out_db=$OUT_DB"
log "duckdb_temp_dir=$DUCKDB_TEMP_DIR"
log "threads=$THREADS mem_limit=$MEM_LIMIT temp_dir=$TEMP_DIR max_temp_size=$MAX_TEMP_SIZE"

###############################################################################
# Processing
###############################################################################

start_epoch="$(date +%s)"
status=0
"${duckdb_cmd[@]}" >>"$LOG_FILE" 2>&1 || status=$?
now_epoch="$(date +%s)"
elapsed=$(( now_epoch - start_epoch ))
if [[ "$status" -ne 0 ]]; then
  log "ERROR: DuckDB execution failed elapsed_seconds=$elapsed work_db_gb=$(bytes_to_gb "$(file_bytes "$WORK_DB")"); see $LOG_FILE"
  exit "$status"
fi
log "DuckDB execution completed elapsed_seconds=$elapsed work_db_gb=$(bytes_to_gb "$(file_bytes "$WORK_DB")")"

###############################################################################
# Final output placement
###############################################################################

[[ -s "$WORK_DB" ]] || { log "ERROR: Work database is missing or empty: $WORK_DB"; exit 1; }

log "Copying completed work DB to output staging path"
cp --reflink=auto "$WORK_DB" "$INSTALL_DB"
if [[ -e "${WORK_DB}.wal" ]]; then
  cp --reflink=auto "${WORK_DB}.wal" "${INSTALL_DB}.wal"
fi

mv -f "$INSTALL_DB" "$OUT_DB"
rm -f "${OUT_DB}.wal"
if [[ -e "${INSTALL_DB}.wal" ]]; then
  mv -f "${INSTALL_DB}.wal" "${OUT_DB}.wal"
fi

###############################################################################
# Final logging
###############################################################################

final_bytes="$(file_bytes "$OUT_DB")"
now_epoch="$(date +%s)"
log "Finished final OMOP packaging"
log "elapsed_seconds=$(( now_epoch - START_EPOCH ))"
log "output_db=$OUT_DB"
log "output_db_gb=$(bytes_to_gb "$final_bytes")"
