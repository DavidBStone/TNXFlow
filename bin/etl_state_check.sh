#!/usr/bin/env bash
set -euo pipefail

# -----------------------------------------------------------------------------
# 1. Read the request
#    Check the action and paths passed in by Nextflow.
# -----------------------------------------------------------------------------
usage() {
  cat >&2 <<'USAGE'
Usage:
  etl_state_check.sh plan [options]
  etl_state_check.sh accept [options] --steps STEP[,STEP...] --reason TEXT
  etl_state_check.sh should-run STEP [options]
  etl_state_check.sh mark-done STEP [options]
  etl_state_check.sh mark-failed STEP [options] --exit-status N --reason TEXT

should-run exit status:
  0  run this step
  10 fresh/accepted; skip this step
  2  blocked/helper error; do not treat as a clean skip

 Supported steps are: RAW_DEDUP|FORMAT_TRINETX|DUPLICATE_CHECK|DEDUPLICATION|BUILD_CDM|FINAL_OMOP_BUILD|OMOP_DQD 
USAGE
  exit 2
}

COMMAND="${1:-}"
[[ -n "$COMMAND" ]] || usage
shift

STEP_ARG=""
case "$COMMAND" in
  plan|accept) ;;
  should-run|mark-done|mark-failed)
    STEP_ARG="${1:-}"
    [[ -n "$STEP_ARG" ]] || usage
    shift
    ;;
  *) usage ;;
esac

# All runtime paths come from the resolved Nextflow configuration.
PROJECT_DIR=""
STATE_DIR=""
LOGS_DIR=""
ETL_DIR=""
SQL_DIR=""
R_DIR=""
WRAPPER_LOGS_DIR=""
RAW_DIR=""
DEDUP_CSV_DIR=""
FORMATTED_DIR=""
OMOP_DIR=""
VOCAB_DIR=""
DQD_OUTPUT_DIR=""
TEMP_DIR=""
OUTPUT_ROOT=""
NEXTFLOW_DIR=""
NEXTFLOW_WORK_DIR=""
NEXTFLOW_CACHE_DIR=""
DUCKDB_BIN=""
PYTHON_BIN=""
CONFIG_SNAPSHOT=""
STEPS_ARG=""
REASON_ARG=""
EXIT_STATUS_ARG=""
SHOULD_RUN_SKIP_EXIT=10

while [[ $# -gt 0 ]]; do
  case "$1" in
    --project-dir) PROJECT_DIR="$2"; shift 2 ;;
    --state-dir) STATE_DIR="$2"; shift 2 ;;
    --logs-dir) LOGS_DIR="$2"; shift 2 ;;
    --wrapper-logs-dir) WRAPPER_LOGS_DIR="$2"; shift 2 ;;
    --etl-dir) ETL_DIR="$2"; shift 2 ;;
    --sql-dir) SQL_DIR="$2"; shift 2 ;;
    --r-dir) R_DIR="$2"; shift 2 ;;
    --raw-dir) RAW_DIR="$2"; shift 2 ;;
    --dedup-csv-dir) DEDUP_CSV_DIR="$2"; shift 2 ;;
    --formatted-dir) FORMATTED_DIR="$2"; shift 2 ;;
    --omop-dir) OMOP_DIR="$2"; shift 2 ;;
    --vocab-dir) VOCAB_DIR="$2"; shift 2 ;;
    --dqd-output-dir) DQD_OUTPUT_DIR="$2"; shift 2 ;;
    --temp-dir) TEMP_DIR="$2"; shift 2 ;;
    --output-root) OUTPUT_ROOT="$2"; shift 2 ;;
    --nextflow-dir) NEXTFLOW_DIR="$2"; shift 2 ;;
    --nextflow-work-dir) NEXTFLOW_WORK_DIR="$2"; shift 2 ;;
    --nextflow-cache-dir) NEXTFLOW_CACHE_DIR="$2"; shift 2 ;;
    --duckdb-bin) DUCKDB_BIN="$2"; shift 2 ;;
    --python-bin) PYTHON_BIN="$2"; shift 2 ;;
    --config-snapshot) CONFIG_SNAPSHOT="$2"; shift 2 ;;
    --steps) STEPS_ARG="$2"; shift 2 ;;
    --reason) REASON_ARG="$2"; shift 2 ;;
    --exit-status) EXIT_STATUS_ARG="$2"; shift 2 ;;
    -h|--help) usage ;;
    *) echo "Unknown option: $1" >&2; usage ;;
  esac
done

for name in PROJECT_DIR STATE_DIR LOGS_DIR ETL_DIR SQL_DIR R_DIR WRAPPER_LOGS_DIR RAW_DIR DEDUP_CSV_DIR FORMATTED_DIR OMOP_DIR VOCAB_DIR DQD_OUTPUT_DIR TEMP_DIR OUTPUT_ROOT NEXTFLOW_DIR NEXTFLOW_WORK_DIR NEXTFLOW_CACHE_DIR DUCKDB_BIN PYTHON_BIN; do
  [[ -n "${!name}" ]] || { echo "Missing required setting: $name" >&2; exit 2; }
done
[[ -f "$CONFIG_SNAPSHOT" ]] || { echo "Missing configuration snapshot: $CONFIG_SNAPSHOT" >&2; exit 2; }

# -----------------------------------------------------------------------------
# 2. Prepare the workspace and read the configuration
#    Use temporary files while loading the policies for this run.
# -----------------------------------------------------------------------------
mkdir -p "$TEMP_DIR"
SNAPSHOT_DIR="$(mktemp -d "$TEMP_DIR/state_XXXXXXXX")"
cleanup() {
  local status=$?
  trap - EXIT INT TERM HUP
  rm -rf -- "$SNAPSHOT_DIR" || true
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP
export TMPDIR="$SNAPSHOT_DIR"

STEPS=(RAW_DEDUP FORMAT_TRINETX DUPLICATE_CHECK DEDUPLICATION BUILD_CDM FINAL_OMOP_BUILD OMOP_DQD)
POLICY_STAGES=(FORMAT_TRINETX DUPLICATE_CHECK DEDUPLICATION BUILD_CDM FINAL_OMOP_BUILD OMOP_DQD)
"$PYTHON_BIN" -c '
import json, sys
with open(sys.argv[1], encoding="utf-8") as handle:
    snapshot = json.load(handle)
    policies = snapshot["cdm_policies"]
    keys = policies["stage_fingerprints"]
    deduplication_keys = snapshot["deduplication"]["stage_fingerprints"]
    cohort_keys = snapshot["cohort"]["stage_fingerprints"]
for stage in sys.argv[2:]:
    print(keys[stage], deduplication_keys.get(stage, ""), cohort_keys.get(stage, ""))
print("1" if policies["resolved"]["include_oncology_and_genomics"] else "0")
' "$CONFIG_SNAPSHOT" "${POLICY_STAGES[@]}" > "$SNAPSHOT_DIR/policy_keys"
mapfile -t policy_keys < "$SNAPSHOT_DIR/policy_keys"
[[ ${#policy_keys[@]} -eq $((${#POLICY_STAGES[@]} + 1)) ]] || { echo "Invalid policy fingerprints in configuration snapshot" >&2; exit 2; }
RULE_05_ENABLED="${policy_keys[-1]}"
declare -A POLICY_FINGERPRINTS
declare -A DEDUPLICATION_FINGERPRINTS
declare -A COHORT_FINGERPRINTS
for index in "${!POLICY_STAGES[@]}"; do
  read -r cdm_key deduplication_key cohort_key <<< "${policy_keys[$index]}"
  POLICY_FINGERPRINTS["${POLICY_STAGES[$index]}"]="$cdm_key"
  DEDUPLICATION_FINGERPRINTS["${POLICY_STAGES[$index]}"]="$deduplication_key"
  COHORT_FINGERPRINTS["${POLICY_STAGES[$index]}"]="$cohort_key"
done
VOCAB_FILES=(CONCEPT.csv CONCEPT_CPT4.csv CONCEPT_ANCESTOR.csv CONCEPT_CLASS.csv CONCEPT_RELATIONSHIP.csv CONCEPT_SYNONYM.csv DOMAIN.csv DRUG_STRENGTH.csv RELATIONSHIP.csv VOCABULARY.csv)
META_FILES=(patient_cohort.csv readme.txt cohort_details.csv dataset_details.csv manifest.csv)
FORMATTED_TABLES=(
  chemo_lines diagnosis encounter genomic lab_result medication_drug
  medication_ingredient oncology_treatment patient procedure tumor
  tumor_properties vitals_signs
)

# -----------------------------------------------------------------------------
# 3. Define what matters to each stage
#    Name the stages, their state files, and the code and settings they use.
# -----------------------------------------------------------------------------
is_meta_file() {
  case "$1" in
    patient_cohort.csv|readme.txt|cohort_details.csv|dataset_details.csv|manifest.csv) return 0 ;;
    *) return 1 ;;
  esac
}

step_index() {
  case "$1" in
    RAW_DEDUP) echo 0 ;;
    FORMAT_TRINETX) echo 1 ;;
    DUPLICATE_CHECK) echo 2 ;;
    DEDUPLICATION) echo 3 ;;
    BUILD_CDM) echo 4 ;;
    FINAL_OMOP_BUILD) echo 5 ;;
    OMOP_DQD) echo 6 ;;
    *) echo -1 ;;
  esac
}

step_label() {
  case "$1" in
    RAW_DEDUP) echo "01 RAW_DEDUP" ;;
    FORMAT_TRINETX) echo "02 FORMAT_TRINETX" ;;
    DUPLICATE_CHECK) echo "03 DUPLICATE_CHECK" ;;
    DEDUPLICATION) echo "04 DEDUPLICATION" ;;
    BUILD_CDM) echo "05 BUILD_CDM" ;;
    FINAL_OMOP_BUILD) echo "06 FINAL_OMOP_BUILD" ;;
    OMOP_DQD) echo "07 OMOP_DQD" ;;
  esac
}

sentinel_name() {
  case "$1" in
    RAW_DEDUP) echo "01_raw_dedup.done" ;;
    FORMAT_TRINETX) echo "02_format.done" ;;
    DUPLICATE_CHECK) echo "03_duplicate_check.done" ;;
    DEDUPLICATION) echo "04_deduplication.done" ;;
    BUILD_CDM) echo "05_build_cdm.done" ;;
    FINAL_OMOP_BUILD) echo "06_final_omop.done" ;;
    OMOP_DQD) echo "07_dqd.done" ;;
  esac
}

failed_name() {
  case "$1" in
    RAW_DEDUP) echo "01_raw_dedup.failed" ;;
    FORMAT_TRINETX) echo "02_format.failed" ;;
    DUPLICATE_CHECK) echo "03_duplicate_check.failed" ;;
    DEDUPLICATION) echo "04_deduplication.failed" ;;
    BUILD_CDM) echo "05_build_cdm.failed" ;;
    FINAL_OMOP_BUILD) echo "06_final_omop.failed" ;;
    OMOP_DQD) echo "07_dqd.failed" ;;
  esac
}

sentinel_path() { printf '%s/%s\n' "$STATE_DIR" "$(sentinel_name "$1")"; }
failed_path() { printf '%s/%s\n' "$STATE_DIR" "$(failed_name "$1")"; }

require_step() {
  [[ "$(step_index "$1")" -ge 0 ]] || { echo "Invalid step: $1" >&2; exit 2; }
}

escape_value() {
  local value=$1
  value=${value//\\/\\\\}
  value=${value//$'\r'/\\r}
  value=${value//$'\n'/\\n}
  printf '%s' "$value"
}

unescape_value() {
  printf '%b' "$1"
}

sentinel_value() {
  local file=$1 key=$2
  [[ -f "$file" ]] || return 1
  awk -F= -v key="$key" '$1 == key {print substr($0, index($0, "=") + 1); found=1} END {exit found ? 0 : 1}' "$file"
}

sentinel_text() {
  local file=$1 key=$2 raw
  if raw=$(sentinel_value "$file" "$key"); then
    unescape_value "$raw"
    return 0
  fi
  if raw=$(sentinel_value "$file" "${key}_b64"); then
    printf '%s' "$raw" | base64 -d 2>/dev/null || true
    return 0
  fi
  return 1
}

raw_data_csvs() {
  [[ -d "$RAW_DIR" ]] || return 0
  { find "$RAW_DIR" -maxdepth 1 -type f -name '*.csv' -printf '%p\n' || true; } |
    while IFS= read -r path; do
      is_meta_file "$(basename "$path")" || printf '%s\n' "$path"
    done |
    sort
}

formatted_parquets() {
  [[ -d "$FORMATTED_DIR" ]] || return 0
  { find "$FORMATTED_DIR" -maxdepth 1 -type f -name '*.parquet' -printf '%p\n' || true; } | sort
}

vocab_files() {
  [[ -d "$VOCAB_DIR" ]] || return 0
  { find "$VOCAB_DIR" -type f -printf '%p\n' || true; } | sort
}

raw_metadata_files() {
  local name
  for name in "${META_FILES[@]}"; do
    [[ -f "$RAW_DIR/$name" ]] && printf '%s\n' "$RAW_DIR/$name"
  done
  return 0
}

renderer_shared_code_deps() {
  printf '%s\n' \
    "$PROJECT_DIR/etl_sql_renderer/__init__.py" \
    "$PROJECT_DIR/etl_sql_renderer/__main__.py" \
    "$PROJECT_DIR/etl_sql_renderer/cli.py" \
    "$PROJECT_DIR/etl_sql_renderer/common.py" \
    "$PROJECT_DIR/etl_sql_renderer/renderers/__init__.py"
}

renderer_code_deps() {
  renderer_shared_code_deps
  printf '%s/etl_sql_renderer/renderers/%s.py\n' "$PROJECT_DIR" "$1"
}

code_deps() {
  case "$1" in
    RAW_DEDUP) printf '%s\n' "$ETL_DIR/dedup_trinetx.sh" ;;
    FORMAT_TRINETX) printf '%s\n' "$ETL_DIR/run_format_trinetx.sh" "$SQL_DIR/format_trinetx.sql" "$PROJECT_DIR/etl_config_resolver/policies.py" ;;
    DUPLICATE_CHECK)
      printf '%s\n' "$ETL_DIR/run_trinetx_duplicate_check.sh" "$SQL_DIR/trinetx_duplicate_check.sql"
      renderer_code_deps duplicate_check
      ;;
    DEDUPLICATION)
      printf '%s\n' "$ETL_DIR/run_trinetx_deduplication.sh" "$SQL_DIR/trinetx_deduplication.sql"
      printf '%s\n' "$PROJECT_DIR/etl_config_resolver/deduplication/__init__.py" \
        "$PROJECT_DIR/etl_config_resolver/deduplication/policy.py" \
        "$PROJECT_DIR/etl_config_resolver/deduplication/plan.py" \
        "$PROJECT_DIR/etl_config_resolver/validation.py" "$PROJECT_DIR/etl_config_resolver/policies.py"
      renderer_code_deps deduplication
      ;;
    BUILD_CDM)
      printf '%s\n' "$ETL_DIR/run_build_cdm.sh" "$SQL_DIR/build_cdm.sql" "$PROJECT_DIR/etl_config_resolver/policies.py"
      renderer_code_deps build_cdm
      ;;
    FINAL_OMOP_BUILD)
      printf '%s\n' "$ETL_DIR/run_final_omop_build.sh" "$SQL_DIR/final_omop_build.sql" \
        "$PROJECT_DIR/etl_config_resolver/policies.py" "$PROJECT_DIR/etl_config_resolver/cohort.py" \
        "$PROJECT_DIR/etl_config_resolver/validation.py"
      renderer_code_deps final_omop_build
      ;;
    OMOP_DQD) printf '%s\n' "$ETL_DIR/run_omop_data_quality_check.sh" "$R_DIR/omop_data_quality_check.R" ;;
  esac
}

configuration_key() {
  local names name
  case "$1" in
    RAW_DEDUP) names=(ETL_DIR RAW_DIR DEDUP_CSV_DIR) ;;
    FORMAT_TRINETX) names=(ETL_DIR SQL_DIR DEDUP_CSV_DIR FORMATTED_DIR DUCKDB_BIN) ;;
    DUPLICATE_CHECK|DEDUPLICATION) names=(ETL_DIR SQL_DIR FORMATTED_DIR DUCKDB_BIN) ;;
    BUILD_CDM) names=(ETL_DIR SQL_DIR FORMATTED_DIR VOCAB_DIR OMOP_DIR DUCKDB_BIN) ;;
    FINAL_OMOP_BUILD) names=(ETL_DIR SQL_DIR RAW_DIR VOCAB_DIR OMOP_DIR DUCKDB_BIN) ;;
    OMOP_DQD) names=(ETL_DIR R_DIR OMOP_DIR DQD_OUTPUT_DIR) ;;
  esac
  {
    for name in "${names[@]}"; do
      printf '%s\0%s\0' "$name" "${!name}"
    done
    if [[ "$1" != RAW_DEDUP ]]; then
      printf 'cdm_policies\0%s\0' "${POLICY_FINGERPRINTS[$1]}"
    fi
    if [[ -n "${DEDUPLICATION_FINGERPRINTS[$1]:-}" ]]; then
      printf 'deduplication\0%s\0' "${DEDUPLICATION_FINGERPRINTS[$1]}"
    fi
    if [[ -n "${COHORT_FINGERPRINTS[$1]:-}" ]]; then
      printf 'cohort\0%s\0' "${COHORT_FINGERPRINTS[$1]}"
    fi
  } | sha256sum | cut -d ' ' -f 1
}

configuration_current() {
  [[ "$(sentinel_value "$1" configuration_key || true)" == "$(configuration_key "$2")" ]]
}

# -----------------------------------------------------------------------------
# 4. Find each stage's inputs and outputs
#    Gather file lists, timestamps, and other details used to check freshness.
# -----------------------------------------------------------------------------
normalize_code_mtimes() {
  local code_mtimes=$1 entry path output=""
  IFS=';' read -r -a entries <<< "$code_mtimes"
  for entry in "${entries[@]}"; do
    [[ -n "$entry" ]] || continue
    path="${entry%%$'\t'*}"
    case "$path" in
      "$PROJECT_DIR/main.nf"|"$PROJECT_DIR/nextflow.config"|"$PROJECT_DIR/bin/etl_state_check.sh") continue ;;
    esac
    [[ -n "$output" ]] && output+=";"
    output+="$entry"
  done
  printf '%s' "$output"
}

sort_state_entries() {
  local entries=$1
  [[ -n "$entries" ]] || return 0
  printf '%s\n' "${entries//;/$'\n'}" | LC_ALL=C sort | paste -sd ';' -
}

normalize_state_key() {
  local key=$1 code_mtimes input_mtimes output_mtimes vocab_mtimes raw_metadata_mtimes input_count output_count missing_count missing_outputs
  [[ "$key" == *"|"* ]] || { printf '%s' "$key"; return; }
  IFS='|' read -r code_mtimes input_mtimes output_mtimes vocab_mtimes raw_metadata_mtimes input_count output_count missing_count missing_outputs <<< "$key"
  printf '%s|%s|%s|%s|%s|%s|%s|%s|%s' \
    "$(sort_state_entries "$(normalize_code_mtimes "$code_mtimes")")" \
    "$(sort_state_entries "$input_mtimes")" \
    "$(sort_state_entries "$output_mtimes")" \
    "$(sort_state_entries "$vocab_mtimes")" \
    "$(sort_state_entries "$raw_metadata_mtimes")" \
    "$input_count" "$output_count" "$missing_count" "$(sort_state_entries "${missing_outputs:-}")"
}

input_paths() {
  case "$1" in
    RAW_DEDUP) raw_data_csvs ;;
    FORMAT_TRINETX)
      local name
      for name in "${FORMATTED_TABLES[@]}"; do
        if [[ "$RULE_05_ENABLED" == "0" ]]; then
          case "$name" in oncology_treatment|tumor|tumor_properties|chemo_lines|genomic) continue ;; esac
        fi
        [[ -f "$DEDUP_CSV_DIR/$name.csv" ]] && printf '%s\n' "$DEDUP_CSV_DIR/$name.csv"
      done
      return 0
      ;;
    DUPLICATE_CHECK) formatted_parquets ;;
    DEDUPLICATION)
      formatted_parquets
      [[ -f "$FORMATTED_DIR/trinetx_duplicate_check.duckdb" ]] && printf '%s\n' "$FORMATTED_DIR/trinetx_duplicate_check.duckdb"
      return 0
      ;;
    BUILD_CDM)
      [[ -f "$FORMATTED_DIR/deduplication.duckdb" ]] && printf '%s\n' "$FORMATTED_DIR/deduplication.duckdb"
      vocab_files
      return 0
      ;;
    FINAL_OMOP_BUILD)
      [[ -f "$OMOP_DIR/cdm_build.duckdb" ]] && printf '%s\n' "$OMOP_DIR/cdm_build.duckdb"
      raw_metadata_files
      vocab_files
      return 0
      ;;
    OMOP_DQD)
      [[ -f "$OMOP_DIR/Trinetx_OMOP_final.duckdb" ]] && printf '%s\n' "$OMOP_DIR/Trinetx_OMOP_final.duckdb"
      return 0
      ;;
  esac
}

expected_outputs() {
  local path table
  case "$1" in
    RAW_DEDUP)
      while IFS= read -r path; do
        printf '%s/%s\n' "$DEDUP_CSV_DIR" "$(basename "$path")"
      done < <(raw_data_csvs)
      ;;
    FORMAT_TRINETX)
      for table in "${FORMATTED_TABLES[@]}"; do
        printf '%s/%s.parquet\n' "$FORMATTED_DIR" "$table"
      done
      ;;
    DUPLICATE_CHECK) printf '%s\n' "$FORMATTED_DIR/trinetx_duplicate_check.duckdb" "$FORMATTED_DIR/trinetx_duplicate_summary.csv" ;;
    DEDUPLICATION) printf '%s\n' "$FORMATTED_DIR/deduplication.duckdb" ;;
    BUILD_CDM) printf '%s\n' "$OMOP_DIR/cdm_build.duckdb" ;;
    FINAL_OMOP_BUILD) printf '%s\n' "$OMOP_DIR/Trinetx_OMOP_final.duckdb" ;;
    OMOP_DQD)
      [[ -d "$DQD_OUTPUT_DIR" ]] || return 0
      { find "$DQD_OUTPUT_DIR" -maxdepth 1 -type f \( -name 'dqd_results_*.json' -o -name 'dqd_results_*.csv' \) -printf '%p\n' || true; } | sort
      ;;
  esac
}

actual_outputs() {
  local path
  while IFS= read -r path; do
    [[ -e "$path" ]] && printf '%s\n' "$path"
  done < <(expected_outputs "$1")
  return 0
}

mtime_list() {
  local path
  while IFS= read -r path; do
    if [[ -e "$path" ]]; then
      printf '%s\t%s\n' "$path" "$(stat -c '%Y' "$path")"
    else
      printf '%s\tMISSING\n' "$path"
    fi
  done
}

newest_mtime() {
  local newest=0 path mtime
  while IFS= read -r path; do
    [[ -e "$path" ]] || continue
    mtime=$(stat -c '%Y' "$path")
    (( mtime > newest )) && newest=$mtime
  done
  echo "$newest"
}

oldest_mtime() {
  local oldest="" path mtime
  while IFS= read -r path; do
    [[ -e "$path" ]] || continue
    mtime=$(stat -c '%Y' "$path")
    [[ -z "$oldest" || "$mtime" -lt "$oldest" ]] && oldest=$mtime
  done
  echo "${oldest:-0}"
}

count_lines() { awk 'END {print NR}'; }
join_lines() { paste -sd ';' -; }

count_files_matching() {
  local dir=$1 pattern=$2
  [[ -d "$dir" ]] || { echo 0; return 0; }
  { find "$dir" -maxdepth 1 -type f -name "$pattern" -printf '%p\n' || true; } | count_lines
}

dqd_json_count() { count_files_matching "$DQD_OUTPUT_DIR" 'dqd_results_*.json'; }
dqd_csv_count() { count_files_matching "$DQD_OUTPUT_DIR" 'dqd_results_*.csv'; }

dqd_outputs_present() {
  local json_count csv_count
  json_count=$(dqd_json_count)
  csv_count=$(dqd_csv_count)
  (( json_count >= 1 && csv_count >= 1 ))
}

file_sizes() {
  local path
  while IFS= read -r path; do
    [[ -f "$path" ]] && printf '%s:%s\n' "$path" "$(stat -c '%s' "$path")"
  done | join_lines
  return 0
}

missing_paths() {
  local path
  while IFS= read -r path; do
    [[ -e "$path" ]] || printf '%s\n' "$path"
  done
}

latest_log() {
  local step=$1 newest_path="" newest_mtime=0 path mtime
  shopt -s nullglob
  case "$step" in
    RAW_DEDUP) patterns=("$WRAPPER_LOGS_DIR"/dedup_trinetx_*.log) ;;
    FORMAT_TRINETX) patterns=("$WRAPPER_LOGS_DIR"/format_*.log "$WRAPPER_LOGS_DIR"/format.log) ;;
    DUPLICATE_CHECK) patterns=("$WRAPPER_LOGS_DIR"/trinetx_duplicate_check_*.log) ;;
    DEDUPLICATION) patterns=("$WRAPPER_LOGS_DIR"/trinetx_deduplication_*.log) ;;
    BUILD_CDM) patterns=("$WRAPPER_LOGS_DIR"/build_cdm_*.log) ;;
    FINAL_OMOP_BUILD) patterns=("$WRAPPER_LOGS_DIR"/final_omop_build_*.log) ;;
    OMOP_DQD) patterns=("$WRAPPER_LOGS_DIR"/omop_data_quality_check_*.log) ;;
  esac
  for path in "${patterns[@]}"; do
    [[ -f "$path" ]] || continue
    mtime=$(stat -c '%Y' "$path")
    if (( mtime > newest_mtime )); then
      newest_mtime=$mtime
      newest_path="$path"
    fi
  done
  shopt -u nullglob
  printf '%s\n' "$newest_path"
}

step_command() {
  case "$1" in
    RAW_DEDUP) echo "$ETL_DIR/dedup_trinetx.sh" ;;
    FORMAT_TRINETX) echo "$ETL_DIR/run_format_trinetx.sh" ;;
    DUPLICATE_CHECK) echo "$ETL_DIR/run_trinetx_duplicate_check.sh" ;;
    DEDUPLICATION) echo "$ETL_DIR/run_trinetx_deduplication.sh" ;;
    BUILD_CDM) echo "$ETL_DIR/run_build_cdm.sh" ;;
    FINAL_OMOP_BUILD) echo "$ETL_DIR/run_final_omop_build.sh" ;;
    OMOP_DQD) echo "$ETL_DIR/run_omop_data_quality_check.sh" ;;
  esac
}

snapshot_step=""
snapshot_status=""
snapshot_reason=""
snapshot_input_paths=""
snapshot_expected_outputs=""
snapshot_actual_outputs=""
snapshot_missing_outputs=""
snapshot_code_mtimes=""
snapshot_input_mtimes=""
snapshot_output_mtimes=""
snapshot_vocab_mtimes=""
snapshot_raw_metadata_mtimes=""
snapshot_state_key=""
snapshot_previous_state_key=""
snapshot_input_count=0
snapshot_output_count=0
snapshot_missing_output_count=0
snapshot_code_newest_mtime=0
snapshot_input_newest_mtime=0
snapshot_output_ref_mtime=0
snapshot_vocab_newest_mtime=0
snapshot_raw_metadata_newest_mtime=0
snapshot_latest_log=""
snapshot_output_sizes=""

# -----------------------------------------------------------------------------
# 5. Gather the current state
#    Record what exists now and flag missing code or required inputs.
# -----------------------------------------------------------------------------
load_snapshot() {
  local step=$1 input_tmp expected_tmp actual_tmp code_tmp vocab_tmp meta_tmp missing_tmp
  input_tmp=$(mktemp)
  expected_tmp=$(mktemp)
  actual_tmp=$(mktemp)
  code_tmp=$(mktemp)
  vocab_tmp=$(mktemp)
  meta_tmp=$(mktemp)
  missing_tmp=$(mktemp)

  input_paths "$step" > "$input_tmp"
  expected_outputs "$step" > "$expected_tmp"
  actual_outputs "$step" > "$actual_tmp"
  code_deps "$step" > "$code_tmp"
  [[ "$step" == "BUILD_CDM" || "$step" == "FINAL_OMOP_BUILD" ]] && vocab_files > "$vocab_tmp" || : > "$vocab_tmp"
  [[ "$step" == "FINAL_OMOP_BUILD" ]] && raw_metadata_files > "$meta_tmp" || : > "$meta_tmp"
  missing_paths < "$expected_tmp" > "$missing_tmp"

  snapshot_step="$step"
  snapshot_input_paths=$(join_lines < "$input_tmp")
  snapshot_expected_outputs=$(join_lines < "$expected_tmp")
  snapshot_actual_outputs=$(join_lines < "$actual_tmp")
  snapshot_missing_outputs=$(join_lines < "$missing_tmp")
  snapshot_input_count=$(count_lines < "$input_tmp")
  snapshot_output_count=$(count_lines < "$actual_tmp")
  snapshot_missing_output_count=$(count_lines < "$missing_tmp")
  snapshot_code_mtimes=$(mtime_list < "$code_tmp" | join_lines)
  snapshot_input_mtimes=$(mtime_list < "$input_tmp" | join_lines)
  snapshot_output_mtimes=$(mtime_list < "$expected_tmp" | join_lines)
  snapshot_vocab_mtimes=$(mtime_list < "$vocab_tmp" | join_lines)
  snapshot_raw_metadata_mtimes=$(mtime_list < "$meta_tmp" | join_lines)
  snapshot_code_newest_mtime=$(newest_mtime < "$code_tmp")
  snapshot_input_newest_mtime=$(newest_mtime < "$input_tmp")
  snapshot_output_ref_mtime=$(oldest_mtime < "$actual_tmp")
  [[ "$step" == "OMOP_DQD" ]] && snapshot_output_ref_mtime=$(newest_mtime < "$actual_tmp")
  snapshot_vocab_newest_mtime=$(newest_mtime < "$vocab_tmp")
  snapshot_raw_metadata_newest_mtime=$(newest_mtime < "$meta_tmp")
  snapshot_latest_log=$(latest_log "$step")
  snapshot_output_sizes=$(file_sizes < "$actual_tmp")
  snapshot_state_key=$(printf '%s|%s|%s|%s|%s|%s|%s|%s|%s' \
    "$snapshot_code_mtimes" "$snapshot_input_mtimes" "$snapshot_output_mtimes" \
    "$snapshot_vocab_mtimes" "$snapshot_raw_metadata_mtimes" \
    "$snapshot_input_count" "$snapshot_output_count" "$snapshot_missing_output_count" \
    "$snapshot_missing_outputs")
  snapshot_previous_state_key=$(sentinel_text "$(sentinel_path "$step")" state_key || true)

  rm -f "$input_tmp" "$expected_tmp" "$actual_tmp" "$code_tmp" "$vocab_tmp" "$meta_tmp" "$missing_tmp"
}

missing_code_reason() {
  local path
  while IFS= read -r path; do
    [[ -f "$path" ]] || { printf 'missing code dependency: %s\n' "$path"; return 0; }
  done < <(code_deps "$1")
  return 1
}

missing_source_reason() {
  local step=$1 count missing=() name
  case "$step" in
    RAW_DEDUP)
      [[ -d "$RAW_DIR" ]] || { echo "missing raw source directory: $RAW_DIR"; return 0; }
      count=$(raw_data_csvs | count_lines)
      [[ "$count" -gt 0 ]] || { echo "no raw data CSV inputs found after excluding selected metadata files"; return 0; }
      ;;
    FORMAT_TRINETX)
      [[ -d "$DEDUP_CSV_DIR" ]] || { echo "missing dedup CSV input directory: $DEDUP_CSV_DIR"; return 0; }
      for name in "${FORMATTED_TABLES[@]}"; do
        if [[ "$RULE_05_ENABLED" == "0" ]]; then
          case "$name" in oncology_treatment|tumor|tumor_properties|chemo_lines|genomic) continue ;; esac
        fi
        [[ -f "$DEDUP_CSV_DIR/$name.csv" ]] || { echo "missing CSV input: $DEDUP_CSV_DIR/$name.csv"; return 0; }
      done
      ;;
    DUPLICATE_CHECK|DEDUPLICATION)
      [[ -d "$FORMATTED_DIR" ]] || { echo "missing formatted input directory: $FORMATTED_DIR"; return 0; }
      if [[ "$step" == DEDUPLICATION && ! -f "$FORMATTED_DIR/trinetx_duplicate_check.duckdb" ]]; then
        echo "missing duplicate-check DB input: $FORMATTED_DIR/trinetx_duplicate_check.duckdb"; return 0
      fi
      for name in encounter lab_result vitals_signs medication_drug medication_ingredient diagnosis procedure; do
        [[ -f "$FORMATTED_DIR/$name.parquet" ]] || { echo "missing parquet input: $FORMATTED_DIR/$name.parquet"; return 0; }
      done
      ;;
    BUILD_CDM)
      [[ -f "$FORMATTED_DIR/deduplication.duckdb" ]] || { echo "missing deduplication DB input: $FORMATTED_DIR/deduplication.duckdb"; return 0; }
      [[ -d "$VOCAB_DIR" ]] || { echo "missing vocab directory: $VOCAB_DIR"; return 0; }
      for name in "${VOCAB_FILES[@]}"; do
        [[ -f "$VOCAB_DIR/$name" ]] || { echo "missing vocab file: $VOCAB_DIR/$name"; return 0; }
      done
      ;;
    FINAL_OMOP_BUILD)
      [[ -f "$OMOP_DIR/cdm_build.duckdb" ]] || { echo "missing CDM build DB input: $OMOP_DIR/cdm_build.duckdb"; return 0; }
      [[ -d "$VOCAB_DIR" ]] || { echo "missing vocab directory: $VOCAB_DIR"; return 0; }
      for name in CONCEPT.csv CONCEPT_CPT4.csv; do
        [[ -f "$VOCAB_DIR/$name" ]] || { echo "missing vocab file: $VOCAB_DIR/$name"; return 0; }
      done
      for name in "${META_FILES[@]}"; do
        [[ -f "$RAW_DIR/$name" ]] || missing+=("$name")
      done
      [[ "${#missing[@]}" -eq 0 ]] || { echo "missing selected raw metadata file(s): ${missing[*]}"; return 0; }
      ;;
    OMOP_DQD)
      [[ -f "$OMOP_DIR/Trinetx_OMOP_final.duckdb" ]] || { echo "missing final OMOP DB input: $OMOP_DIR/Trinetx_OMOP_final.duckdb"; return 0; }
      ;;
  esac
  return 1
}

# -----------------------------------------------------------------------------
# 6. Decide which stages are ready
#    Compare current files with saved state and account for upstream stages.
# -----------------------------------------------------------------------------
accepted_override_current() {
  local file=$1 mode previous_key
  [[ -f "$file" ]] || return 1
  mode=$(sentinel_value "$file" mode || true)
  [[ "$mode" == "accept" ]] || return 1
  configuration_current "$file" "$snapshot_step" || return 1
  previous_key=$(sentinel_text "$file" state_key || true)
  [[ "$(normalize_state_key "$previous_key")" == "$(normalize_state_key "$snapshot_state_key")" ]]
}

base_state() {
  local step=$1 file failed reason failed_mtime done_mtime previous_key previous_reason
  load_snapshot "$step"
  file=$(sentinel_path "$step")
  failed=$(failed_path "$step")

  if accepted_override_current "$file"; then
    previous_reason=$(sentinel_text "$file" accepted_reason || true)
    snapshot_status="FRESH"
    snapshot_reason="manually accepted without execution; reason: ${previous_reason:-not recorded}"
    return
  fi

  if reason=$(missing_code_reason "$step"); then
    snapshot_status="BLOCKED"; snapshot_reason="$reason"; return
  fi
  if reason=$(missing_source_reason "$step"); then
    snapshot_status="BLOCKED"; snapshot_reason="$reason"; return
  fi

  if [[ "$step" == "OMOP_DQD" ]]; then
    local json_count csv_count
    json_count=$(dqd_json_count)
    csv_count=$(dqd_csv_count)
    if (( json_count < 1 || csv_count < 1 )); then
      snapshot_status="STALE"; snapshot_reason="missing expected DQD json/csv output(s)"; return
    fi
  elif (( snapshot_missing_output_count > 0 )); then
    snapshot_status="STALE"; snapshot_reason="missing expected output(s): $snapshot_missing_outputs"; return
  fi

  if [[ -f "$failed" ]]; then
    failed_mtime=$(stat -c '%Y' "$failed")
    done_mtime=0
    [[ -f "$file" ]] && done_mtime=$(stat -c '%Y' "$file")
    if (( failed_mtime > done_mtime )); then
      snapshot_status="FAILED"
      snapshot_reason="$(sentinel_text "$failed" reason || echo "last wrapper run failed")"
      return
    fi
  fi

  if [[ ! -f "$file" ]]; then
    if (( snapshot_input_newest_mtime > 0 && snapshot_output_ref_mtime > 0 && snapshot_input_newest_mtime > snapshot_output_ref_mtime )); then
      snapshot_status="STALE"; snapshot_reason="input newer than output"; return
    fi
    if (( snapshot_code_newest_mtime > 0 && snapshot_output_ref_mtime > 0 && snapshot_code_newest_mtime > snapshot_output_ref_mtime )); then
      snapshot_status="STALE"; snapshot_reason="code dependency newer than output"; return
    fi
    if (( snapshot_vocab_newest_mtime > 0 && snapshot_output_ref_mtime > 0 && snapshot_vocab_newest_mtime > snapshot_output_ref_mtime )); then
      snapshot_status="STALE"; snapshot_reason="vocab file newer than output"; return
    fi
    if (( snapshot_raw_metadata_newest_mtime > 0 && snapshot_output_ref_mtime > 0 && snapshot_raw_metadata_newest_mtime > snapshot_output_ref_mtime )); then
      snapshot_status="STALE"; snapshot_reason="selected raw metadata newer than output"; return
    fi
    snapshot_status="STALE"; snapshot_reason="no sentinel found"; return
  fi
  configuration_current "$file" "$step" || { snapshot_status="STALE"; snapshot_reason="configuration changed or not recorded"; return; }
  previous_key=$(sentinel_text "$file" state_key || true)
  [[ "$(normalize_state_key "$previous_key")" == "$(normalize_state_key "$snapshot_state_key")" ]] || { snapshot_status="STALE"; snapshot_reason="mtime state changed"; return; }

  snapshot_status="FRESH"
  snapshot_reason="outputs current and mtime state unchanged"
}

declare -A PLAN_STATUS PLAN_REASON

compute_plan() {
  local step idx prev prev_status
  for step in "${STEPS[@]}"; do
    base_state "$step"
    idx=$(step_index "$step")
    if (( idx > 0 )); then
      prev="${STEPS[$((idx - 1))]}"
      prev_status="${PLAN_STATUS[$prev]}"
      if [[ "$prev_status" == "BLOCKED" ]]; then
        snapshot_status="BLOCKED"; snapshot_reason="upstream $prev blocked"
      elif [[ "$prev_status" != "FRESH" ]]; then
        snapshot_status="STALE"; snapshot_reason="upstream $prev ${prev_status,,}"
      fi
    fi
    PLAN_STATUS["$step"]="$snapshot_status"
    PLAN_REASON["$step"]="$snapshot_reason"
  done
}

# -----------------------------------------------------------------------------
# 7. Report or record the result
#    Print a plan or save acceptance, success, and failure records.
# -----------------------------------------------------------------------------
report_plan() {
  local ts report_file step name label
  compute_plan
  ts=$(date +%F_%H%M%S)
  mkdir -p "$LOGS_DIR"
  report_file="$LOGS_DIR/plan_${ts}.txt"
  {
    echo "TriNetX Nextflow ETL plan"
    echo "Resolved directories:"
    for name in PROJECT_DIR STATE_DIR LOGS_DIR ETL_DIR SQL_DIR R_DIR WRAPPER_LOGS_DIR RAW_DIR DEDUP_CSV_DIR FORMATTED_DIR OMOP_DIR VOCAB_DIR DQD_OUTPUT_DIR TEMP_DIR OUTPUT_ROOT NEXTFLOW_DIR NEXTFLOW_WORK_DIR NEXTFLOW_CACHE_DIR; do
      label="${name,,}"
      [[ "$name" == LOGS_DIR ]] && label=nextflow_logs_dir
      [[ "$name" == WRAPPER_LOGS_DIR ]] && label=logs_dir
      printf '  %-24s %s\n' "$label" "${!name}"
    done
    echo "Mode: plan"
    echo
    for step in "${STEPS[@]}"; do
      printf '%-22s %-7s %s\n' "$(step_label "$step")" "${PLAN_STATUS[$step]}" "${PLAN_REASON[$step]}"
    done
    echo
    echo "Planned action:"
    echo "- plan mode only; no ETL commands executed"
    echo "- rerun with --mode execute to run stale steps"
    echo
    echo "Plan log: $report_file"
  } | tee "$report_file"
}

write_text_field() {
  local key=$1 value=$2
  printf '%s=%s\n' "$key" "$(escape_value "$value")"
}

write_state_file() {
  local step=$1 status=$2 mode=$3 reason=$4 target=$5 tmp start_ts end_ts
  start_ts=$(date --iso-8601=seconds)
  end_ts="$start_ts"
  tmp="${target}.tmp.$$"
  mkdir -p "$STATE_DIR"
  {
    printf 'step=%s\nstatus=%s\nmode=%s\n' "$step" "$status" "$mode"
    printf 'start_timestamp=%s\nend_timestamp=%s\nwritten_at=%s\n' "$start_ts" "$end_ts" "$end_ts"
    write_text_field reason "$reason"
    write_text_field command "$(step_command "$step")"
    write_text_field input_paths "$snapshot_input_paths"
    write_text_field expected_output_paths "$snapshot_expected_outputs"
    write_text_field output_paths "$snapshot_actual_outputs"
    write_text_field missing_output_paths "$snapshot_missing_outputs"
    printf 'input_count=%s\noutput_count=%s\nmissing_output_count=%s\n' "$snapshot_input_count" "$snapshot_output_count" "$snapshot_missing_output_count"
    printf 'code_newest_mtime=%s\nnewest_input_mtime=%s\noutput_reference_mtime=%s\n' "$snapshot_code_newest_mtime" "$snapshot_input_newest_mtime" "$snapshot_output_ref_mtime"
    printf 'vocab_newest_mtime=%s\nraw_metadata_newest_mtime=%s\n' "$snapshot_vocab_newest_mtime" "$snapshot_raw_metadata_newest_mtime"
    write_text_field code_mtimes "$snapshot_code_mtimes"
    write_text_field input_mtimes "$snapshot_input_mtimes"
    write_text_field output_mtimes "$snapshot_output_mtimes"
    write_text_field vocab_mtimes "$snapshot_vocab_mtimes"
    write_text_field raw_metadata_mtimes "$snapshot_raw_metadata_mtimes"
    write_text_field configuration_key "$(configuration_key "$step")"
    write_text_field config_snapshot "$CONFIG_SNAPSHOT"
    write_text_field paths_config_version "1"
    write_text_field state_key "$snapshot_state_key"
    write_text_field previous_state_key "$snapshot_previous_state_key"
    write_text_field output_file_sizes "$snapshot_output_sizes"
    printf 'latest_matching_log=%s\nwrapper_logs_dir=%s\nduckdb_bin=%s\nnextflow_project_dir=%s\n' "$snapshot_latest_log" "$WRAPPER_LOGS_DIR" "$DUCKDB_BIN" "$PROJECT_DIR"
    printf 'nextflow_run_name=%s\nnextflow_session_id=%s\n' "${NXF_RUN_NAME:-}" "${NXF_SESSION_ID:-}"
    if [[ "$mode" == "accept" ]]; then
      printf 'accepted_without_execution=true\naccepted_at=%s\naccepted_by=%s\naccepted_step=%s\naccepted_scope=manual user override\noutputs_reused=true\n' "$end_ts" "${USER:-unknown}" "$step"
      write_text_field accepted_reason "$REASON_ARG"
    else
      printf 'accepted_without_execution=false\n'
    fi
    [[ "$mode" == "execute" ]] && printf 'exit_status=0\n'
    [[ "$mode" == "failed" ]] && printf 'exit_status=%s\n' "${EXIT_STATUS_ARG:-unknown}"
  } > "$tmp"
  mv -f "$tmp" "$target"
}

accept_steps() {
  local step
  [[ -n "$STEPS_ARG" ]] || { echo "--mode accept requires --steps" >&2; exit 2; }
  [[ -n "$REASON_ARG" ]] || { echo "--mode accept requires --reason" >&2; exit 2; }
  IFS=',' read -r -a selected_steps <<< "$STEPS_ARG"
  for step in "${selected_steps[@]}"; do
    step="${step//[[:space:]]/}"
    require_step "$step"
    load_snapshot "$step"
    write_state_file "$step" FRESH accept "manually accepted without execution; reason: $REASON_ARG" "$(sentinel_path "$step")"
    rm -f "$(failed_path "$step")"
    printf '%s FRESH manually accepted without execution; reason: %s\n' "$(step_label "$step")" "$REASON_ARG"
  done
}

mark_done() {
  local step=$1
  require_step "$step"
  load_snapshot "$step"
  if [[ "$step" == "OMOP_DQD" ]] && ! dqd_outputs_present; then
    REASON_ARG="wrapper completed but expected DQD json/csv output(s) are missing"
    EXIT_STATUS_ARG=2
    write_state_file "$step" FAILED failed "$REASON_ARG" "$(failed_path "$step")"
    echo "$REASON_ARG" >&2
    exit 2
  fi
  if [[ "$step" != "OMOP_DQD" && "$snapshot_missing_output_count" -gt 0 ]]; then
    REASON_ARG="wrapper completed but expected output(s) are missing: $snapshot_missing_outputs"
    EXIT_STATUS_ARG=2
    write_state_file "$step" FAILED failed "$REASON_ARG" "$(failed_path "$step")"
    echo "$REASON_ARG" >&2
    exit 2
  fi
  write_state_file "$step" FRESH execute "wrapper completed successfully" "$(sentinel_path "$step")"
  rm -f "$(failed_path "$step")"
  printf '%s FRESH wrapper completed successfully\n' "$(step_label "$step")"
}

mark_failed() {
  local step=$1
  require_step "$step"
  [[ -n "$EXIT_STATUS_ARG" ]] || EXIT_STATUS_ARG=1
  [[ -n "$REASON_ARG" ]] || REASON_ARG="wrapper failed with exit status $EXIT_STATUS_ARG"
  load_snapshot "$step"
  write_state_file "$step" FAILED failed "$REASON_ARG" "$(failed_path "$step")"
  printf '%s FAILED %s\n' "$(step_label "$step")" "$REASON_ARG" >&2
}

# -----------------------------------------------------------------------------
# 8. Return the decision to Nextflow
#    Run, skip, or block a stage according to its current status.
# -----------------------------------------------------------------------------
should_run() {
  local step=$1
  require_step "$step"
  compute_plan
  printf '%s %s %s\n' "$(step_label "$step")" "${PLAN_STATUS[$step]}" "${PLAN_REASON[$step]}" >&2
  case "${PLAN_STATUS[$step]}" in
    FRESH) exit "$SHOULD_RUN_SKIP_EXIT" ;;
    STALE|FAILED|UNKNOWN) exit 0 ;;
    BLOCKED) exit 2 ;;
    *) exit 2 ;;
  esac
}

case "$COMMAND" in
  plan) report_plan ;;
  accept) accept_steps ;;
  should-run) should_run "$STEP_ARG" ;;
  mark-done) mark_done "$STEP_ARG" ;;
  mark-failed) mark_failed "$STEP_ARG" ;;
esac
