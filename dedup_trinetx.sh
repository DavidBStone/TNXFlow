#!/usr/bin/env bash

#Author: David B. Stone
#Removes exact row duplicates from raw trinetx csv tables and saves in a new directory  
set -euo pipefail

RAW_DIR="/mnt/dev/sda1/Trinetx_2025"
OUT_DIR="/mnt/dev/sda1/Trinetx_2025_dedup26"
TMP_BASE="/mnt/dev/nvme1n1p1/tmp_sort_trinetx"

SORT_MEM="${SORT_MEM:-256G}"
PARALLEL="${PARALLEL:-32}"

mkdir -p "$OUT_DIR" "$TMP_BASE"

start_epoch="$(date +%s)"

shopt -s nullglob
for IN in "$RAW_DIR"/*.csv; do
  base="$(basename "$IN")"
  OUT="$OUT_DIR/$base"

  # Skip if output exists and is non-empty
  [[ -s "$OUT" ]] && continue

  TMPDIR="$TMP_BASE/$base.tmp"
  mkdir -p "$TMPDIR"

  head -n 1 "$IN" > "$OUT"

  tail -n +2 "$IN" \
    | LC_ALL=C sort -u --parallel="$PARALLEL" -S "$SORT_MEM" -T "$TMPDIR" \
    >> "$OUT"

  rm -rf "$TMPDIR"
done

end_epoch="$(date +%s)"
elapsed="$((end_epoch - start_epoch))"

printf 'Total elapsed: %dh %dm %ds\n' \
  "$((elapsed/3600))" "$(((elapsed%3600)/60))" "$((elapsed%60))"
