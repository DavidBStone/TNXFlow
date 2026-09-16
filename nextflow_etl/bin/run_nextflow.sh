#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." >/dev/null 2>&1 && pwd)"
NEXTFLOW_BIN="${NEXTFLOW_BIN:-nextflow}"
export NXF_HOME="${NXF_HOME:-$PROJECT_DIR/nextflow_home}"
export NXF_OFFLINE="${NXF_OFFLINE:-true}"

# Forward parameter/configuration options to a process-free resolution pass.
# Execution-only options (including resume) belong to the actual run.
args=("$@")
resolve_args=()
run_args=()
work_override=""
for ((i=0; i<${#args[@]}; i++)); do
  case "${args[i]}" in
    --*|-params-file|-c|-C|-profile|-params-file=*|-c=*|-C=*|-profile=*)
      resolve_args+=("${args[i]}")
      run_args+=("${args[i]}")
      if [[ "${args[i]}" != *=* && $((i+1)) -lt ${#args[@]} && "${args[i+1]}" != -* ]]; then
        resolve_args+=("${args[i+1]}")
        run_args+=("${args[i+1]}")
        i=$((i+1))
      fi
      ;;
    -w|-work-dir)
      [[ $((i+1)) -lt ${#args[@]} ]] || { echo "Missing value for ${args[i]}" >&2; exit 2; }
      work_override="${args[i+1]}"
      i=$((i+1))
      ;;
    -w=*|-work-dir=*) work_override="${args[i]#*=}" ;;
    *) run_args+=("${args[i]}") ;;
  esac
done
if [[ -n "$work_override" ]]; then
  resolve_args+=(--nextflow_work_dir "$work_override")
fi

BOOT_DIR="$(mktemp -d "${TMPDIR:-/tmp}/trinetx_paths.XXXXXXXX")"
cleanup() {
  local status=$?
  trap - EXIT INT TERM HUP
  rm -rf -- "$BOOT_DIR" || true
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP

status=0
ETL_RESOLVE_PATHS="$BOOT_DIR/paths" NXF_CACHE_DIR="$BOOT_DIR/cache" \
  "$NEXTFLOW_BIN" -log "$BOOT_DIR/resolve.log" \
  run "$PROJECT_DIR/main_ETL.nf" \
  -work-dir "$BOOT_DIR/work" "${resolve_args[@]}" \
  >"$BOOT_DIR/resolve.out" 2>&1 || status=$?
if [[ "$status" -ne 0 ]]; then
  cat "$BOOT_DIR/resolve.out" >&2
  exit "$status"
fi
mapfile -d '' -t engine_paths < "$BOOT_DIR/paths"
[[ ${#engine_paths[@]} -eq 3 ]] || { echo "Invalid resolved engine paths" >&2; exit 2; }

WORK_DIR="${engine_paths[0]}"
export NXF_CACHE_DIR="${engine_paths[1]}"
LOG_DIR="${engine_paths[2]}"
mkdir -p "$WORK_DIR" "$NXF_CACHE_DIR" "$LOG_DIR"
LOG_FILE="$LOG_DIR/nextflow_$(date +%F_%H%M%S)_$$.log"
rm -rf -- "$BOOT_DIR"
trap - EXIT INT TERM HUP
unset ETL_RESOLVE_PATHS

# Keep the caller's directory so relative paths and configuration discovery agree.
exec "$NEXTFLOW_BIN" -log "$LOG_FILE" \
  run "$PROJECT_DIR/main_ETL.nf" -resume "${run_args[@]}" \
  -work-dir "$WORK_DIR" --nextflow_work_dir "$WORK_DIR"
