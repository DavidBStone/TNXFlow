#!/usr/bin/env bash
#Author: David B. Stone
#Removes exact row duplicates from raw trinetx csv tables and saves in a new directory 

set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" >/dev/null 2>&1 && pwd)"
STAMP="$(date +%F_%H%M%S)"

RAW_DIR="${RAW_DIR:-/mnt/dev/sda1/Trinetx_2025}"
OUT_DIR="${OUT_DIR:-/mnt/dev/sda1/Trinetx_2025_dedup26}"
TMP_BASE="${TMP_BASE:-/mnt/dev/nvme1n1p1/tmp_sort_trinetx_1M}"
LOG_DIR="${LOG_DIR:-$SCRIPT_DIR/logs}"
LOG_FILE="${LOG_FILE:-$LOG_DIR/dedup_trinetx_${STAMP}.log}"

SORT_MEM="${SORT_MEM:-256G}"
PARALLEL="${PARALLEL:-32}"

CURRENT_TMPDIR=""
CURRENT_TMP_OUT=""

cleanup() {
  local status=$?
  trap - EXIT INT TERM HUP
  if [[ -n "$CURRENT_TMPDIR" ]]; then
    rm -rf "$CURRENT_TMPDIR"
  fi
  if [[ -n "$CURRENT_TMP_OUT" ]]; then
    rm -f "$CURRENT_TMP_OUT"
  fi
  exit "$status"
}
trap cleanup EXIT INT TERM HUP

mkdir -p "$OUT_DIR" "$TMP_BASE" "$LOG_DIR"

log() {
  printf '[%s] %s\n' "$(date --iso-8601=seconds)" "$*" | tee -a "$LOG_FILE"
}

start_epoch="$(date +%s)"
log "Starting TriNetX CSV deduplication"
log "RAW_DIR=$RAW_DIR"
log "OUT_DIR=$OUT_DIR"
log "TMP_BASE=$TMP_BASE"
log "SORT_MEM=$SORT_MEM PARALLEL=$PARALLEL"

shopt -s nullglob
for IN in "$RAW_DIR"/*.csv; do
  base="$(basename "$IN")"
  OUT="$OUT_DIR/$base"
  TMP_OUT="$OUT.tmp.$STAMP.$$"

  # Skip if output exists and is non-empty
  if [[ -s "$OUT" ]]; then
    log "SKIP $base: existing output"
    continue
  fi

  TMPDIR="$TMP_BASE/$base.tmp"
  CURRENT_TMPDIR="$TMPDIR"
  CURRENT_TMP_OUT="$TMP_OUT"
  mkdir -p "$TMPDIR"

  log "START $base"
  head -n 1 "$IN" > "$TMP_OUT"

  tail -n +2 "$IN" \
    | LC_ALL=C sort -u --parallel="$PARALLEL" -S "$SORT_MEM" -T "$TMPDIR" \
    >> "$TMP_OUT"

  mv -f "$TMP_OUT" "$OUT"
  rm -rf "$TMPDIR"
  CURRENT_TMPDIR=""
  CURRENT_TMP_OUT=""
  log "DONE $base"
done

end_epoch="$(date +%s)"
elapsed="$((end_epoch - start_epoch))"

log "$(printf 'Total elapsed: %dh %dm %ds' "$((elapsed/3600))" "$(((elapsed%3600)/60))" "$((elapsed%60))")"
