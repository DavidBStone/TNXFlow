#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat >&2 <<'USAGE'
Usage: run_duckdb.sh [--readonly] DATABASE_FILE SQL_FILE

Execute one SQL file against one DuckDB database. DUCKDB_BIN must name the
DuckDB executable. LOG_DIR and TEMP_BASE identify the shared roots for a
per-job log and private temporary directory. Set NUMACTL=1 with NUMACTL_BIN
and NUMA_NODES to bind the job to the configured NUMA nodes. SQL output and
errors are streamed to the caller and captured in the job log. Set
LOG_DUCKDB_OUTPUT=0 to suppress successful SQL output; failures remain visible.
USAGE
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  [[ $# -eq 1 ]] || { usage; exit 2; }
  usage
  exit 0
fi

readonly_mode=0
if [[ "${1:-}" == "--readonly" ]]; then
  readonly_mode=1
  shift
fi
if [[ $# -ne 2 || -z "$1" || -z "$2" ]]; then
  usage
  exit 2
fi

database_file=$1
sql_file=$2
duckdb_bin=${DUCKDB_BIN:?Set DUCKDB_BIN to the DuckDB executable}
log_dir=${LOG_DIR:?Set LOG_DIR through Nextflow}
temp_base=${TEMP_BASE:?Set TEMP_BASE through Nextflow}
log_duckdb_output=${LOG_DUCKDB_OUTPUT:-1}
case "$log_duckdb_output" in 0|1) ;; *) echo 'LOG_DUCKDB_OUTPUT must be 0 or 1' >&2; exit 2 ;; esac

command -v "$duckdb_bin" >/dev/null 2>&1 || {
  printf 'run_duckdb.sh: DuckDB executable not found: %s\n' "$duckdb_bin" >&2
  exit 2
}
[[ -f "$sql_file" && -r "$sql_file" ]] || {
  printf 'run_duckdb.sh: SQL file is missing or unreadable: %s\n' "$sql_file" >&2
  exit 2
}

for command_name in date mktemp tee; do
  command -v "$command_name" >/dev/null 2>&1 || {
    printf 'run_duckdb.sh: required command not found: %s\n' "$command_name" >&2
    exit 2
  }
done

duckdb_cmd=("$duckdb_bin" -bail)
if [[ "$readonly_mode" == 1 ]]; then
  duckdb_cmd+=(-readonly)
fi
duckdb_cmd+=("$database_file" -f "$sql_file")

numactl_mode=${NUMACTL:-0}
case "$numactl_mode" in
  0) ;;
  1)
    numactl_bin=${NUMACTL_BIN:?Set NUMACTL_BIN when NUMACTL=1}
    numa_nodes=${NUMA_NODES:?Set NUMA_NODES when NUMACTL=1}
    command -v "$numactl_bin" >/dev/null 2>&1 || {
      printf 'run_duckdb.sh: numactl executable not found: %s\n' "$numactl_bin" >&2
      exit 2
    }
    duckdb_cmd=("$numactl_bin" "--interleave=$numa_nodes" "${duckdb_cmd[@]}")
    ;;
  *)
    printf 'run_duckdb.sh: NUMACTL must be 0 or 1, got: %s\n' "$numactl_mode" >&2
    exit 2
    ;;
esac

mkdir -p -- "$log_dir" "$temp_base"
[[ -d "$log_dir" && -w "$log_dir" ]] || {
  printf 'run_duckdb.sh: log directory is not writable: %s\n' "$log_dir" >&2
  exit 2
}
[[ -d "$temp_base" && -w "$temp_base" ]] || {
  printf 'run_duckdb.sh: temporary directory is not writable: %s\n' "$temp_base" >&2
  exit 2
}

stamp=$(date +%Y%m%d_%H%M%S)
current_tmp_dir=$(mktemp -d "$temp_base/duckdb.XXXXXXXX")
log_file="$log_dir/duckdb_${stamp}_$$.log"
export TMPDIR="$current_tmp_dir"

log() {
  printf '[%s] %s\n' "$(date --iso-8601=seconds)" "$*" | tee -a "$log_file"
}

cleanup() {
  local status=$?
  trap - EXIT INT TERM HUP
  set +e
  [[ -z "$current_tmp_dir" ]] || rm -rf -- "$current_tmp_dir"
  if [[ "$status" -ne 0 ]]; then
    log "FAILED database=$database_file sql=$sql_file exit_status=$status"
  fi
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP

start_epoch=$(date +%s)
log "Starting DuckDB SQL job"
log "database=$database_file sql=$sql_file readonly=$readonly_mode"
log "duckdb=$duckdb_bin numa=$numactl_mode temp_dir=$current_tmp_dir"

set +e
if [[ "$log_duckdb_output" == 1 ]]; then
  "${duckdb_cmd[@]}" 2>&1 | tee -a "$log_file"
  pipe_status=("${PIPESTATUS[@]}")
  status=${pipe_status[0]}
  [[ "$status" -ne 0 ]] || status=${pipe_status[1]}
else
  sql_output="$current_tmp_dir/sql.out"
  "${duckdb_cmd[@]}" > "$sql_output" 2>&1
  status=$?
  if [[ "$status" -ne 0 ]]; then
    tee -a "$log_file" < "$sql_output"
  fi
fi
set -e
if [[ "$status" -ne 0 ]]; then
  exit "$status"
fi

end_epoch=$(date +%s)
log "Completed database=$database_file sql=$sql_file elapsed_sec=$((end_epoch - start_epoch))"
