#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat >&2 <<'USAGE'
Usage: dedup_trinetx.sh INPUT_CSV OUTPUT_CSV

Remove exact duplicate data rows from one CSV, preserving its first header row.
The input and output must have the same basename. SORT_MEM, PARALLEL,
TEMP_BASE, and LOG_DIR are supplied by the workflow. NUMACTL=1 also requires
NUMACTL_BIN and NUMA_NODES.
SORT_SPILL_ALLOWANCE_BYTES is a planning allowance only; GNU sort does not
enforce a maximum temporary-file size.
USAGE
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  [[ $# -eq 1 ]] || { usage; exit 2; }
  usage
  exit 0
fi
[[ $# -eq 2 && -n "$1" && -n "$2" ]] || { usage; exit 2; }

input_csv=$1
output_csv=$2
sort_mem=${SORT_MEM:?Set SORT_MEM through Nextflow}
parallel=${PARALLEL:?Set PARALLEL through Nextflow}
temp_base=${TEMP_BASE:?Set TEMP_BASE through Nextflow}
log_dir=${LOG_DIR:?Set LOG_DIR through Nextflow}
numactl_mode=${NUMACTL:-0}
sort_bin=${SORT_BIN:-sort}

[[ "$input_csv" == *.csv ]] || {
  printf 'dedup_trinetx.sh: input must be a selected .csv file: %s\n' "$input_csv" >&2
  exit 2
}
[[ -f "$input_csv" && -r "$input_csv" ]] || {
  printf 'dedup_trinetx.sh: input CSV is missing or unreadable: %s\n' "$input_csv" >&2
  exit 2
}
[[ "$(basename -- "$input_csv")" == "$(basename -- "$output_csv")" ]] || {
  printf 'dedup_trinetx.sh: output must keep the input basename (%s)\n' \
    "$(basename -- "$input_csv")" >&2
  exit 2
}
[[ "$(realpath -e -- "$input_csv")" != "$(realpath -m -- "$output_csv")" ]] || {
  printf 'dedup_trinetx.sh: input and output paths must differ\n' >&2
  exit 2
}
[[ "$parallel" =~ ^[1-9][0-9]*$ ]] || {
  printf 'dedup_trinetx.sh: PARALLEL must be a positive integer: %s\n' "$parallel" >&2
  exit 2
}
[[ -n "$sort_mem" ]] || {
  printf 'dedup_trinetx.sh: SORT_MEM must not be empty\n' >&2
  exit 2
}
[[ -s "$input_csv" ]] || {
  printf 'dedup_trinetx.sh: input CSV is empty: %s\n' "$input_csv" >&2
  exit 2
}

for command_name in head tail "$sort_bin" tee mktemp realpath date; do
  command -v "$command_name" >/dev/null 2>&1 || {
    printf 'dedup_trinetx.sh: required command not found: %s\n' "$command_name" >&2
    exit 2
  }
done

sort_cmd=("$sort_bin")
case "$numactl_mode" in
  0) ;;
  1)
    numactl_bin=${NUMACTL_BIN:?Set NUMACTL_BIN when NUMACTL=1}
    numa_nodes=${NUMA_NODES:?Set NUMA_NODES when NUMACTL=1}
    command -v "$numactl_bin" >/dev/null 2>&1 || {
      printf 'dedup_trinetx.sh: numactl executable not found: %s\n' "$numactl_bin" >&2
      exit 2
    }
    sort_cmd=("$numactl_bin" "--interleave=$numa_nodes" "$sort_bin")
    ;;
  *)
    printf 'dedup_trinetx.sh: NUMACTL must be 0 or 1, got: %s\n' "$numactl_mode" >&2
    exit 2
    ;;
esac

output_dir=$(dirname -- "$output_csv")
mkdir -p -- "$output_dir" "$temp_base" "$log_dir"
[[ -d "$temp_base" && -w "$temp_base" ]] || {
  printf 'dedup_trinetx.sh: temporary directory is not writable: %s\n' "$temp_base" >&2
  exit 2
}
[[ -d "$output_dir" && -w "$output_dir" ]] || {
  printf 'dedup_trinetx.sh: output directory is not writable: %s\n' "$output_dir" >&2
  exit 2
}

stamp=$(date +%Y%m%d_%H%M%S)
base=$(basename -- "$input_csv")
log_file="$log_dir/dedup_${base%.csv}_${stamp}_$$.log"
current_tmp_dir=$(mktemp -d "$temp_base/raw_dedup.XXXXXXXX")
current_tmp_output=$(mktemp --tmpdir="$output_dir" ".${base}.tmp.XXXXXXXX")
export TMPDIR="$current_tmp_dir"

log() {
  printf '[%s] %s\n' "$(date --iso-8601=seconds)" "$*" | tee -a "$log_file"
}

cleanup() {
  local status=$?
  trap - EXIT INT TERM HUP
  set +e
  [[ -z "$current_tmp_dir" ]] || rm -rf -- "$current_tmp_dir"
  [[ -z "$current_tmp_output" ]] || rm -f -- "$current_tmp_output"
  if [[ "$status" -ne 0 ]]; then
    log "FAILED input=$input_csv exit_status=$status"
  fi
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP

start_epoch=$(date +%s)
log "Starting raw CSV deduplication"
log "input=$input_csv"
log "output=$output_csv"
log "sort_memory=$sort_mem parallel=$parallel"
log "sort_temp_dir=$current_tmp_dir"
log "sort_spill_allowance_bytes=${SORT_SPILL_ALLOWANCE_BYTES:-unspecified} enforced=false"

head -n 1 -- "$input_csv" > "$current_tmp_output"
tail -n +2 -- "$input_csv" \
  | LC_ALL=C "${sort_cmd[@]}" -u --parallel="$parallel" -S "$sort_mem" -T "$current_tmp_dir" \
    >> "$current_tmp_output" 2>> "$log_file"

[[ -s "$current_tmp_output" ]] || {
  log "ERROR: staged output is missing or empty"
  exit 1
}
mv -f -- "$current_tmp_output" "$output_csv"
current_tmp_output=''
rm -rf -- "$current_tmp_dir"
current_tmp_dir=''
end_epoch=$(date +%s)
log "Completed input=$input_csv output=$output_csv elapsed_sec=$((end_epoch - start_epoch))"
