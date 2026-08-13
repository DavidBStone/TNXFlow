#!/usr/bin/env bash
set -euo pipefail

###############################################################################
# TriNetX CSV -> curated Parquet using DuckDB and format_trinetx.sql.
#
# Runtime defaults are intentionally aggressive for the dual EPYC / 512GB box,
# but every knob remains overrideable through the nohup environment.
#
# Environment knobs:
#   DUCKDB_BIN=...       path to duckdb cli
#   THREADS=96           DuckDB threads
#   MEMORY_LIMIT=500GB   DuckDB memory cap
#   JOBS=1               number of tables processed concurrently
#   NUMACTL=1            use numactl --interleave=all when available
#   IN_DIR=...           input CSV directory
#   OUT_DIR=...          output Parquet directory
#   SQL_FILE=...         SQL template path
###############################################################################

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" >/dev/null 2>&1 && pwd)"
STAMP="$(date +%F_%H%M%S)"

IN_DIR="${IN_DIR:-/mnt/dev/sda1/Trinetx_2025_dedup26}"
OUT_DIR="${OUT_DIR:-/mnt/dev/sda1/Trinetx_2025_formatted}"
LOG_DIR="${LOG_DIR:-${SCRIPT_DIR}/logs}"
LOG_FILE="${LOG_FILE:-${LOG_DIR}/format_${STAMP}.log}"
SQL_FILE="${SQL_FILE:-${SCRIPT_DIR}/format_trinetx.sql}"
DEFAULT_DUCKDB_BIN="/home/davidbstone_admin/.duckdb/cli/1.4.4/duckdb"
if [[ -x "$DEFAULT_DUCKDB_BIN" ]]; then
  DUCKDB_BIN="${DUCKDB_BIN:-$DEFAULT_DUCKDB_BIN}"
else
  DUCKDB_BIN="${DUCKDB_BIN:-duckdb}"
fi
DATE_SUFFIX="${DATE_SUFFIX:-_yyyymm}"

THREADS="${THREADS:-96}"
MEMORY_LIMIT="${MEMORY_LIMIT:-500GB}"
JOBS="${JOBS:-1}"
NUMACTL="${NUMACTL:-1}"

CLEAN_NVME_TMP=0
NVME_TMP_ROOT="${NVME_TMP_ROOT:-/mnt/dev/nvme1n1p1/tmp_duckdb_trinetx}"
if [[ -d "/mnt/dev/nvme1n1p1" ]]; then
  if [[ -z "${NVME_TMP:-}" ]]; then
    NVME_TMP="$NVME_TMP_ROOT/format_trinetx_${STAMP}_$$"
    CLEAN_NVME_TMP=1
  fi
  mkdir -p "$NVME_TMP"
  export TMPDIR="$NVME_TMP"
fi

mkdir -p "$OUT_DIR" "$LOG_DIR"
: > "$LOG_FILE"

timestamp() { date +"%Y-%m-%d %H:%M:%S"; }

log() {
  echo "[$(timestamp)] $*" | tee -a "$LOG_FILE" >/dev/null
}

cleanup() {
  local status=$?
  trap - EXIT INT TERM HUP
  if [[ "$CLEAN_NVME_TMP" == "1" && -n "${NVME_TMP:-}" ]]; then
    rm -rf "$NVME_TMP"
  fi
  exit "$status"
}
trap cleanup EXIT INT TERM HUP

if ! command -v "$DUCKDB_BIN" >/dev/null 2>&1; then
  log "ERROR: duckdb CLI not found: $DUCKDB_BIN"
  log "Set DUCKDB_BIN to your installed path, e.g.:"
  log "DUCKDB_BIN=\"$HOME/.duckdb/cli/1.4.4/duckdb\" $0"
  exit 1
fi

if [[ ! -f "$SQL_FILE" ]]; then
  log "ERROR: SQL template not found: $SQL_FILE"
  exit 1
fi

sql_quote() {
  local value=$1
  value=${value//\'/\'\'}
  printf '%s' "$value"
}

set_table_metadata() {
  local table=$1
  cols=()
  date_cols=()

  case "$table" in
    patient)
      cols=(patient_id sex race ethnicity marital_status year_of_birth reason_yob_missing month_year_death death_date_source_id patient_regional_location source_id)
      ;;
    oncology_treatment)
      cols=(patient_id diagnosis_date tumor_site_code_system tumor_site_code morphology_code_system morphology_code oncology_treatment_start_date oncology_treatment_code_system oncology_treatment_code derived_by_TriNetX source_id)
      ;;
    tumor)
      cols=(patient_id diagnosis_date observation_date tumor_site_code_system tumor_site_code morphology_code_system morphology_code stage_code_system stage_code tumor_size number_of_lymph_nodes metastatic derived_by_TriNetX source_id)
      ;;
    vitals_signs)
      cols=(patient_id encounter_id code_system code date value text_value units_of_measure derived_by_TriNetX source_id)
      date_cols=(date)
      ;;
    tumor_properties)
      cols=(patient_id diagnosis_date observation_date tumor_site_code_system tumor_site_code morphology_code_system morphology_code tumor_property_code_system tumor_property_code derived_by_TriNetX source_id)
      date_cols=(diagnosis_date observation_date)
      ;;
    chemo_lines)
      cols=(patient_id start_date line derived_by_TriNetX source_id)
      ;;
    genomic)
      cols=(patient_id code_system code test_date derived_by_TriNetX source_id)
      ;;
    medication_drug)
      cols=(patient_id encounter_id unique_id code_system code start_date route brand strength quantity_dispensed days_supply derived_by_TriNetX source_id)
      date_cols=(start_date)
      ;;
    medication_ingredient)
      cols=(patient_id encounter_id unique_id code_system code start_date route brand strength derived_by_TriNetX source_id)
      date_cols=(start_date)
      ;;
    lab_result)
      cols=(patient_id encounter_id code_system code date lab_result_num_val lab_result_text_val units_of_measure derived_by_TriNetX source_id)
      date_cols=(date)
      ;;
    encounter)
      cols=(encounter_id patient_id start_date end_date type start_date_derived_by_TriNetX end_date_derived_by_TriNetX derived_by_TriNetX source_id)
      date_cols=(start_date end_date)
      ;;
    diagnosis)
      cols=(patient_id encounter_id code_system code principal_diagnosis_indicator admitting_diagnosis reason_for_visit date derived_by_TriNetX source_id)
      date_cols=(date)
      ;;
    procedure)
      cols=(patient_id encounter_id code_system code principal_procedure_indicator date derived_by_TriNetX source_id)
      date_cols=(date)
      ;;
    *)
      log "ERROR: unsupported table: $table"
      return 2
      ;;
  esac
}

build_columns_schema() {
  local i
  for i in "${!cols[@]}"; do
    if (( i + 1 < ${#cols[@]} )); then
      printf "        '%s': 'VARCHAR',\n" "${cols[$i]}"
    else
      printf "        '%s': 'VARCHAR'\n" "${cols[$i]}"
    fi
  done
}

has_date_col() {
  local needle=$1
  local c
  for c in "${date_cols[@]}"; do
    [[ "$c" == "$needle" ]] && return 0
  done
  return 1
}

build_select_list() {
  local exprs=()
  local c
  for c in "${cols[@]}"; do
    exprs+=("    src.${c}")
  done
  for c in "${date_cols[@]}"; do
    exprs+=("    CAST(SUBSTR(CAST(src.${c} AS VARCHAR), 1, 6) AS INTEGER) AS ${c}${DATE_SUFFIX}")
  done

  local i
  for i in "${!exprs[@]}"; do
    if (( i + 1 < ${#exprs[@]} )); then
      printf '%s,\n' "${exprs[$i]}"
    else
      printf '%s\n' "${exprs[$i]}"
    fi
  done
}

render_sql() {
  local csv=$1
  local out_tmp=$2
  local rendered_sql=$3
  local columns_schema select_list template

  columns_schema="$(build_columns_schema)"
  select_list="$(build_select_list)"
  template="$(<"$SQL_FILE")"

  template="${template//__THREADS__/$THREADS}"
  template="${template//__MEMORY_LIMIT__/$MEMORY_LIMIT}"
  template="${template//__TMPDIR__/$(sql_quote "${TMPDIR:-/tmp}")}"
  template="${template//__CSV__/$(sql_quote "$csv")}"
  template="${template//__OUT_TMP__/$(sql_quote "$out_tmp")}"
  template="${template//__COLUMNS_SCHEMA__/$columns_schema}"
  template="${template//__SELECT_LIST__/$select_list}"

  printf '%s\n' "$template" > "$rendered_sql"
}

run_table() {
  local table=$1
  local csv="${IN_DIR}/${table}.csv"
  local out="${OUT_DIR}/${table}.parquet"
  local out_tmp="${out}.tmp_${STAMP}_$$"
  local rendered_sql="${TMPDIR:-/tmp}/format_${table}_${STAMP}_$$.sql"

  if [[ ! -f "$csv" ]]; then
    log "SKIP ${table}: missing ${csv}"
    return 0
  fi

  set_table_metadata "$table"

  log "START ${table} -> ${out}"
  {
    echo "=== ${table} ==="
    echo "CSV: ${csv}"
    echo "OUT: ${out}"
    echo "OUT_TMP: ${out_tmp}"
    echo "SQL_TEMPLATE: ${SQL_FILE}"
    echo "RENDERED_SQL: ${rendered_sql}"
    echo "THREADS: ${THREADS}"
    echo "MEMORY_LIMIT: ${MEMORY_LIMIT}"
    echo "JOBS: ${JOBS}"
    echo "NUMACTL: ${NUMACTL}"
    echo "TMPDIR: ${TMPDIR:-<default>}"
    echo "EXPLICIT_SCHEMA: yes"
    echo "GLOBAL_ORDER_BY: no"
    echo "Started: $(timestamp)"
  } >>"$LOG_FILE"

  rm -f "$out_tmp"
  render_sql "$csv" "$out_tmp" "$rendered_sql"

  local sql_text
  sql_text="$(<"$rendered_sql")"

  local duckdb_cmd=("$DUCKDB_BIN" -unsigned -c "$sql_text")
  if [[ "$NUMACTL" == "1" ]] && command -v numactl >/dev/null 2>&1; then
    duckdb_cmd=(numactl --interleave=all "${duckdb_cmd[@]}")
  fi

  set +e
  /usr/bin/time -f "elapsed_sec=%e cpu_pct=%P max_rss_kb=%M" \
    "${duckdb_cmd[@]}" >>"$LOG_FILE" 2>&1
  local rc=$?
  set -e

  if [[ $rc -ne 0 ]]; then
    log "FAIL ${table} (rc=${rc}) see ${LOG_FILE}"
    rm -f "$out_tmp"
    return $rc
  fi

  if [[ ! -f "$out_tmp" ]]; then
    log "FAIL ${table}: expected output not found: ${out_tmp}"
    return 2
  fi

  mv -f "$out_tmp" "$out"
  log "DONE  ${table} (see ${LOG_FILE})"
}

ALL_TABLES=(patient oncology_treatment tumor vitals_signs tumor_properties chemo_lines genomic medication_drug medication_ingredient lab_result encounter diagnosis procedure)

if [[ -n "${TABLES:-}" ]]; then
  read -r -a TABLE_LIST <<<"${TABLES}"
else
  TABLE_LIST=("${ALL_TABLES[@]}")
fi

log "Input:  ${IN_DIR}"
log "Output: ${OUT_DIR}"
log "SQL:    ${SQL_FILE}"
log "Tables: ${TABLE_LIST[*]}"
log "Threads: ${THREADS}, Memory: ${MEMORY_LIMIT}, Jobs: ${JOBS}, Numactl: ${NUMACTL}"
log "Optimizations: explicit CSV schemas, no format-time global ORDER BY"
log "----"

running=0
pids=()
fail=0

if [[ "$JOBS" -le 1 ]]; then
  for t in "${TABLE_LIST[@]}"; do
    run_table "$t" || fail=1
  done
  if [[ $fail -ne 0 ]]; then
    log "ONE OR MORE TABLES FAILED"
    exit 1
  fi
  log "ALL DONE"
  exit 0
fi

waitn_ok=0
(wait -n) 2>/dev/null && waitn_ok=1 || true

for t in "${TABLE_LIST[@]}"; do
  run_table "$t" &
  pids+=($!)
  ((running+=1))

  if (( running >= JOBS )); then
    if (( waitn_ok == 1 )); then
      wait -n || fail=1
      ((running-=1))
    else
      wait "${pids[0]}" || fail=1
      pids=("${pids[@]:1}")
      ((running-=1))
    fi
  fi
done

for pid in "${pids[@]}"; do
  wait "$pid" || fail=1
done

if [[ $fail -ne 0 ]]; then
  log "ONE OR MORE TABLES FAILED"
  exit 1
fi

log "ALL DONE"
