#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
export NXF_HOME="${NXF_HOME:-$PROJECT_DIR/nextflow_home}"
export NXF_OFFLINE="${NXF_OFFLINE:-true}"

# Execution controls only. Never forward arbitrary Nextflow/configuration flags.
mode=plan steps='' until_step='' reason=''
while [[ $# -gt 0 ]]; do
  option=${1%%=*}
  case "$option" in
    -h|--help)
      echo 'Usage: run_nextflow.sh [--mode plan|execute|accept] [--steps STEP,...] [--until STEP] [--reason TEXT]'
      echo 'Edit repository paths.yaml, machine.yaml, and cdm_policies.yaml for configuration. CLI configuration overrides are not supported.'
      exit 0 ;;
    --mode|--steps|--until|--reason)
      if [[ "$1" == *=* ]]; then value=${1#*=}; shift
      else
        [[ $# -ge 2 && "$2" != --* ]] || { echo "Error: missing value for $1" >&2; exit 2; }
        value=$2; shift 2
      fi
      case "$option" in
        --mode) mode=$value ;; --steps) steps=$value ;;
        --until) until_step=$value ;; --reason) reason=$value ;;
      esac ;;
    *) echo "Error: unsupported option '$1'. Settings come from repository configuration files; configuration/work-directory overrides are disabled." >&2; exit 2 ;;
  esac
done
case "$mode" in plan|execute|accept) ;; *) echo "Error: invalid --mode '$mode'." >&2; exit 2 ;; esac
valid_step() {
  case "$1" in RAW_DEDUP|FORMAT_TRINETX|DUPLICATE_CHECK|DEDUPLICATION|BUILD_CDM|FINAL_OMOP_BUILD|OMOP_DQD) return 0 ;; *) return 1 ;; esac
}
if [[ -n "$steps" ]]; then
  [[ "$mode" == accept ]] || { echo 'Error: --steps is only supported with --mode accept; use --until for execute.' >&2; exit 2; }
  IFS=',' read -r -a selected_steps <<< "$steps"
  for step in "${selected_steps[@]}"; do
    valid_step "$step" || { echo "Error: invalid step '$step'." >&2; exit 2; }
  done
fi
if [[ -n "$until_step" ]]; then
  [[ "$mode" == execute ]] && valid_step "$until_step" || { echo 'Error: --until requires execute and a valid stage.' >&2; exit 2; }
fi
if [[ "$mode" == accept && ( -z "$steps" || -z "${reason//[[:space:]]/}" ) ]]; then
  echo 'Error: accept requires --steps and a nonempty --reason.' >&2; exit 2
fi

BOOT_FILE="$(mktemp "${TMPDIR:-/tmp}/trinetx_preflight.XXXXXXXX")"
trap 'rm -f -- "$BOOT_FILE"' EXIT
# Run synchronously so preflight failure cannot be lost in process substitution.
bash "$PROJECT_DIR/bin/etl_preflight.sh" > "$BOOT_FILE"
mapfile -d '' -t resolved < "$BOOT_FILE"
[[ ${#resolved[@]} -eq 9 ]] || { echo 'Error: invalid preflight output.' >&2; exit 2; }
export ETL_CONFIG_SNAPSHOT="${resolved[0]}"
WORK_DIR=${resolved[1]}
export NXF_CACHE_DIR="${resolved[2]}"
LOG_DIR=${resolved[3]}
NEXTFLOW_BIN=${resolved[4]}
export JAVA_CMD="${resolved[5]}"
export ETL_NXF_CPUS="${resolved[6]}"
export ETL_NXF_MEMORY_BYTES="${resolved[7]}"
export ETL_NXF_BASH="${resolved[8]}"
# Nextflow gives NXF_JAVA_HOME precedence over JAVA_CMD. The snapshot owns Java
# selection; likewise, inherited CLI options must not bypass the launcher.
unset NXF_JAVA_HOME NXF_CLI_OPTS
mkdir -p "$WORK_DIR" "$NXF_CACHE_DIR" "$LOG_DIR"
LOG_FILE="$LOG_DIR/nextflow_$(date +%F_%H%M%S)_$$.log"
run_args=(--mode "$mode")
[[ -z "$steps" ]] || run_args+=(--steps "$steps")
[[ -z "$until_step" ]] || run_args+=(--until "$until_step")
[[ -z "$reason" ]] || run_args+=(--reason "$reason")
MAIN_SCRIPT="$PROJECT_DIR/main_ETL.nf"
[[ -f "$MAIN_SCRIPT" ]] || MAIN_SCRIPT="$PROJECT_DIR/main.nf"
rm -f -- "$BOOT_FILE"
trap - EXIT
# -C isolates this run from launch-directory/user config and profile overrides.
# Native engine paths below are internal outputs of preflight, not user options.
exec "$NEXTFLOW_BIN" -C "$PROJECT_DIR/nextflow.config" -log "$LOG_FILE" \
  run "$MAIN_SCRIPT" -resume -work-dir "$WORK_DIR" "${run_args[@]}"
