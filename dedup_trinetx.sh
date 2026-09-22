#!/usr/bin/env bash
# Author: David B. Stone
# Removes exact row duplicates from raw TriNetX CSV tables and saves them in a new directory.

set -euo pipefail

###############################################################################
# Initialization
###############################################################################

[[ $# -eq 0 ]] || { echo "This wrapper accepts no command-line arguments; run it through Nextflow." >&2; exit 2; }

NUMACTL_BIN="${NUMACTL_BIN:?Set NUMACTL_BIN through Nextflow}"
NUMA_NODES="${NUMA_NODES?Set NUMA_NODES through Nextflow}"
NUMACTL="${NUMACTL:?Set NUMACTL through Nextflow}"

STAMP="$(date +%F_%H%M%S)"

RAW_DIR="${RAW_DIR:?Set RAW_DIR through Nextflow}"
OUT_DIR="${OUT_DIR:?Set OUT_DIR through Nextflow}"
TEMP_BASE="${TEMP_BASE:?Set TEMP_BASE through Nextflow}"
LOG_DIR="${LOG_DIR:?Set LOG_DIR through Nextflow}"
LOG_FILE="$LOG_DIR/dedup_trinetx_${STAMP}.log"

SORT_MEM="${SORT_MEM:?Set SORT_MEM through Nextflow}"
PARALLEL="${PARALLEL:?Set PARALLEL through Nextflow}"

sort_cmd=(sort)
if [[ "$NUMACTL" == "1" ]]; then
  sort_cmd=("$NUMACTL_BIN" "--interleave=$NUMA_NODES" "${sort_cmd[@]}")
fi

CURRENT_TMPDIR=""
CURRENT_TMP_OUT=""
CURRENT_TABLE=""
PROCESSED_COUNT=0

###############################################################################
# Working directories and cleanup
###############################################################################

mkdir -p "$OUT_DIR" "$TEMP_BASE" "$LOG_DIR"

log() {
  printf '[%s] %s\n' "$(date --iso-8601=seconds)" "$*" | tee -a "$LOG_FILE"
}

cleanup() {
  local status=$?
  trap - EXIT INT TERM HUP
  set +e
  if [[ "$status" -ne 0 ]]; then
    log "FAILED table=${CURRENT_TABLE:-none} exit_status=$status"
  fi
  if [[ -n "$CURRENT_TMPDIR" ]]; then
    rm -rf -- "$CURRENT_TMPDIR"
  fi
  if [[ -n "$CURRENT_TMP_OUT" ]]; then
    rm -f -- "$CURRENT_TMP_OUT"
  fi
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP

###############################################################################
# Input and requirement validation
###############################################################################

[[ -d "$RAW_DIR" ]] || { log "ERROR: missing RAW_DIR: $RAW_DIR"; exit 2; }
[[ -r "$RAW_DIR" ]] || { log "ERROR: RAW_DIR is not readable: $RAW_DIR"; exit 2; }
[[ -w "$OUT_DIR" ]] || { log "ERROR: OUT_DIR is not writable: $OUT_DIR"; exit 2; }
[[ -w "$TEMP_BASE" ]] || { log "ERROR: TEMP_BASE is not writable: $TEMP_BASE"; exit 2; }
[[ "$PARALLEL" =~ ^[1-9][0-9]*$ ]] || { log "ERROR: PARALLEL must be a positive integer: $PARALLEL"; exit 2; }

for required_command in head tail sort tee; do
  command -v "$required_command" >/dev/null 2>&1 || {
    log "ERROR: required command not found: $required_command"
    exit 2
  }
done

shopt -s nullglob
INPUT_FILES=("$RAW_DIR"/*.csv)
(( ${#INPUT_FILES[@]} > 0 )) || { log "ERROR: no CSV input files found in $RAW_DIR"; exit 2; }

###############################################################################
# Run-configuration logging
###############################################################################

start_epoch="$(date +%s)"
log "Starting TriNetX CSV deduplication"
log "RAW_DIR=$RAW_DIR"
log "OUT_DIR=$OUT_DIR"
log "TEMP_BASE=$TEMP_BASE"
log "LOG_FILE=$LOG_FILE"
log "INPUT_COUNT=${#INPUT_FILES[@]}"
log "SORT_MEM=$SORT_MEM PARALLEL=$PARALLEL"

###############################################################################
# Processing
###############################################################################

for IN in "${INPUT_FILES[@]}"; do
  base="$(basename "$IN")"
  OUT="$OUT_DIR/$base"
  TMP_OUT="$OUT.tmp"
  TMPDIR="$TEMP_BASE/raw_dedup_$base.tmp"
  CURRENT_TABLE="$base"

  # Remove wrapper-owned partials left by an interrupted prior execution.
  rm -rf -- "$TMPDIR"
  rm -f -- "$TMP_OUT"

  CURRENT_TMPDIR="$TMPDIR"
  CURRENT_TMP_OUT="$TMP_OUT"
  mkdir -p "$TMPDIR"

  log "START $base"
  head -n 1 "$IN" > "$TMP_OUT"

  #Remove hashrow dupes
  tail -n +2 "$IN" \
    | LC_ALL=C "${sort_cmd[@]}" -u --parallel="$PARALLEL" -S "$SORT_MEM" -T "$TMPDIR" \
    >> "$TMP_OUT"

  #############################################################################
  # Final output
  #############################################################################

  [[ -s "$TMP_OUT" ]] || { log "FAIL $base: expected staged output is missing or empty: $TMP_OUT"; exit 1; }
  mv -f "$TMP_OUT" "$OUT"
  rm -rf "$TMPDIR"
  CURRENT_TMPDIR=""
  CURRENT_TMP_OUT=""
  ((PROCESSED_COUNT+=1))
  log "DONE $base"
  CURRENT_TABLE=""
done

###############################################################################
# Final log
###############################################################################

end_epoch="$(date +%s)"
elapsed="$((end_epoch - start_epoch))"

log "TriNetX CSV deduplication completed successfully"
log "PROCESSED_COUNT=$PROCESSED_COUNT"
log "FINAL_OUTPUT_DIR=$OUT_DIR"
log "$(printf 'Total elapsed: %dh %dm %ds' "$((elapsed/3600))" "$(((elapsed%3600)/60))" "$((elapsed%60))")"
