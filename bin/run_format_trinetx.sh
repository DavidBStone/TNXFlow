#!/usr/bin/env bash
set -euo pipefail

###############################################################################
# TriNetX CSV -> curated Parquet using DuckDB and format_trinetx.sql.
# Resolved configuration is supplied by Nextflow.
###############################################################################

###############################################################################
# Initialization
###############################################################################

[[ $# -eq 0 ]] || { echo "This wrapper accepts no command-line arguments; run it through Nextflow." >&2; exit 2; }

NUMACTL_BIN="${NUMACTL_BIN:?Set NUMACTL_BIN through Nextflow}"
NUMA_NODES="${NUMA_NODES?Set NUMA_NODES through Nextflow}"
MAX_TEMP_SIZE="${MAX_TEMP_SIZE:?Set MAX_TEMP_SIZE through Nextflow}"
TIME_BIN="${TIME_BIN:?Set TIME_BIN through Nextflow}"

STAMP="$(date +%F_%H%M%S)"
start_epoch="$(date +%s)"

IN_DIR="${IN_DIR:?Set IN_DIR through Nextflow}"
OUT_DIR="${OUT_DIR:?Set OUT_DIR through Nextflow}"
LOG_DIR="${LOG_DIR:?Set LOG_DIR through Nextflow}"
LOG_FILE="${LOG_DIR}/format_${STAMP}.log"
SQL_FILE="${SQL_FILE:?Set SQL_FILE through Nextflow}"
DUCKDB_BIN="${DUCKDB_BIN:?Set DUCKDB_BIN through Nextflow}"

THREADS="${THREADS:?Set THREADS through Nextflow}"
MEMORY_LIMIT="${MEMORY_LIMIT:?Set MEMORY_LIMIT through Nextflow}"
JOBS="${JOBS:?Set JOBS through Nextflow}"
NUMACTL="${NUMACTL:?Set NUMACTL through Nextflow}"
RULE_01_ENABLED="${RULE_01_ENABLED:?Set RULE_01_ENABLED through Nextflow}"
RULE_02_ENABLED="${RULE_02_ENABLED:?Set RULE_02_ENABLED through Nextflow}"
RULE_05_ENABLED="${RULE_05_ENABLED:?Set RULE_05_ENABLED through Nextflow}"

ALL_TABLES=(patient oncology_treatment tumor vitals_signs tumor_properties chemo_lines genomic medication_drug medication_ingredient lab_result encounter diagnosis procedure)
TABLE_LIST=("${ALL_TABLES[@]}")

###############################################################################
# Working directories and cleanup
###############################################################################

TEMP_BASE="${TEMP_BASE:?Set TEMP_BASE through Nextflow}"
TEMP_DIR="$TEMP_BASE/format_trinetx_${STAMP}_$$"
mkdir -p "$TEMP_DIR"
export TMPDIR="$TEMP_DIR"

mkdir -p "$OUT_DIR" "$LOG_DIR"

for table in "${ALL_TABLES[@]}"; do
  rm -f "$OUT_DIR/${table}.parquet.tmp"
done

timestamp() { date +"%Y-%m-%d %H:%M:%S"; }

log() {
  printf '[%s] %s\n' "$(timestamp)" "$*" >>"$LOG_FILE"
}

cleanup() {
  local status=$?
  trap - EXIT INT TERM HUP
  rm -rf -- "$TEMP_DIR"
  exit "$status"
}
trap cleanup EXIT INT TERM HUP

###############################################################################
# Input and requirement validation
###############################################################################

[[ -d "$IN_DIR" ]] || { log "ERROR: input directory not found: $IN_DIR"; exit 1; }
[[ -r "$IN_DIR" ]] || { log "ERROR: input directory is not readable: $IN_DIR"; exit 1; }
[[ -w "$OUT_DIR" ]] || { log "ERROR: output directory is not writable: $OUT_DIR"; exit 1; }
[[ -w "$TMPDIR" ]] || { log "ERROR: temporary directory is not writable: $TMPDIR"; exit 1; }
[[ "$THREADS" =~ ^[1-9][0-9]*$ ]] || { log "ERROR: THREADS must be a positive integer: $THREADS"; exit 1; }
[[ "$JOBS" =~ ^[1-9][0-9]*$ ]] || { log "ERROR: JOBS must be a positive integer: $JOBS"; exit 1; }
[[ "$RULE_01_ENABLED" =~ ^[01]$ ]] || { log "ERROR: RULE_01_ENABLED must be 0 or 1"; exit 1; }
[[ "$RULE_02_ENABLED" =~ ^[01]$ ]] || { log "ERROR: RULE_02_ENABLED must be 0 or 1"; exit 1; }
[[ "$RULE_05_ENABLED" =~ ^[01]$ ]] || { log "ERROR: RULE_05_ENABLED must be 0 or 1"; exit 1; }
(( ${#TABLE_LIST[@]} > 0 )) || { log "ERROR: no input tables selected"; exit 1; }
[[ -x "$TIME_BIN" ]] || { log "ERROR: required executable not found: $TIME_BIN"; exit 1; }

if ! command -v "$DUCKDB_BIN" >/dev/null 2>&1; then
  log "ERROR: duckdb CLI not found: $DUCKDB_BIN"
  log "Set executables.duckdb in machine.yaml to your installed path."
  exit 1
fi

if [[ ! -f "$SQL_FILE" ]]; then
  log "ERROR: SQL template not found: $SQL_FILE"
  exit 1
fi

for table in "${TABLE_LIST[@]}"; do
  if [[ "$RULE_05_ENABLED" == "0" ]]; then
    case "$table" in oncology_treatment|tumor|tumor_properties|chemo_lines|genomic) continue ;; esac
  fi
  [[ -f "$IN_DIR/$table.csv" ]] || { log "ERROR: input CSV not found: $IN_DIR/$table.csv"; exit 1; }
done

###############################################################################
# Execution staging
###############################################################################

sql_quote() {
  local value=$1
  value=${value//\'/\'\'}
  printf '%s' "$value"
}

set_table_metadata() {
  local table=$1
  cols=()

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
      ;;
    tumor_properties)
      cols=(patient_id diagnosis_date observation_date tumor_site_code_system tumor_site_code morphology_code_system morphology_code tumor_property_code_system tumor_property_code derived_by_TriNetX source_id)
      ;;
    chemo_lines)
      cols=(patient_id start_date line derived_by_TriNetX source_id)
      ;;
    genomic)
      cols=(patient_id code_system code test_date derived_by_TriNetX source_id)
      ;;
    medication_drug)
      cols=(patient_id encounter_id unique_id code_system code start_date route brand strength quantity_dispensed days_supply derived_by_TriNetX source_id)
      ;;
    medication_ingredient)
      cols=(patient_id encounter_id unique_id code_system code start_date route brand strength derived_by_TriNetX source_id)
      ;;
    lab_result)
      cols=(patient_id encounter_id code_system code date lab_result_num_val lab_result_text_val units_of_measure derived_by_TriNetX source_id)
      ;;
    encounter)
      cols=(encounter_id patient_id start_date end_date type start_date_derived_by_TriNetX end_date_derived_by_TriNetX derived_by_TriNetX source_id)
      ;;
    diagnosis)
      cols=(patient_id encounter_id code_system code principal_diagnosis_indicator admitting_diagnosis reason_for_visit date derived_by_TriNetX source_id)
      ;;
    procedure)
      cols=(patient_id encounter_id code_system code principal_procedure_indicator date derived_by_TriNetX source_id)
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

build_select_list() {
  local exprs=()
  local c
  for c in "${cols[@]}"; do
    exprs+=("    src.${c}")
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
  local spill_dir=$4
  local columns_schema select_list rule_01_filter rule_02_filter template

  columns_schema="$(build_columns_schema)"
  select_list="$(build_select_list)"
  rule_01_filter='TRUE'
  if [[ "$RULE_01_ENABLED" == "1" && "$table" == "encounter" ]]; then
    rule_01_filter='src.start_date IS NULL OR src.end_date IS NULL OR src.start_date <= src.end_date'
  fi
  rule_02_filter='TRUE'
  if [[ "$RULE_02_ENABLED" == "1" && "$table" == "patient" ]]; then
    rule_02_filter='TRY_CAST(src.year_of_birth AS INTEGER) IS NOT NULL'
  fi
  template="$(<"$SQL_FILE")"

  template="${template//__THREADS__/$THREADS}"
  template="${template//__MEMORY_LIMIT__/$MEMORY_LIMIT}"
  template="${template//__MAX_TEMP_SIZE__/$MAX_TEMP_SIZE}"
  template="${template//__TMPDIR__/$(sql_quote "$spill_dir")}"
  template="${template//__CSV__/$(sql_quote "$csv")}"
  template="${template//__OUT_TMP__/$(sql_quote "$out_tmp")}"
  template="${template//__COLUMNS_SCHEMA__/$columns_schema}"
  template="${template//__SELECT_LIST__/$select_list}"
  template="${template//__RULE_01_FILTER__/$rule_01_filter}"
  template="${template//__RULE_02_FILTER__/$rule_02_filter}"

  printf '%s\n' "$template" > "$rendered_sql"
}

run_table() {
  local table=$1
  local csv="${IN_DIR}/${table}.csv"
  local out="${OUT_DIR}/${table}.parquet"
  local out_tmp="${out}.tmp"
  local rendered_sql="$TMPDIR/format_${table}_${STAMP}_$$.sql"

  set_table_metadata "$table" || return $?

  if [[ "$RULE_05_ENABLED" == "0" ]]; then
    case "$table" in
      oncology_treatment|tumor|tumor_properties|chemo_lines|genomic)
        local empty_columns=() column
        for column in "${cols[@]}"; do
          empty_columns+=("NULL::VARCHAR AS \"${column}\"")
        done
        local empty_select
        empty_select="$(IFS=,; echo "${empty_columns[*]}")"
        if ! "$DUCKDB_BIN" -unsigned -c "COPY (SELECT ${empty_select} WHERE false) TO '$(sql_quote "$out_tmp")' (FORMAT PARQUET, COMPRESSION ZSTD);" >>"$LOG_FILE" 2>&1; then
          log "FAIL ${table}: could not write empty policy-excluded parquet"
          return 1
        fi
        mv -f "$out_tmp" "$out" || { log "FAIL ${table}: could not install output"; return 1; }
        log "DONE  ${table} -> ${out} (policy-excluded empty schema)"
        return
        ;;
    esac
  fi

  log "START ${table} -> ${out}"
  {
    echo "=== ${table} ==="
    echo "CSV: ${csv}"
    echo "OUT: ${out}"
    echo "OUT_TMP: ${out_tmp}"
    echo "RENDERED_SQL: ${rendered_sql}"
  } >>"$LOG_FILE"

  local spill_dir="$TMPDIR/spill_$table"
  mkdir -p "$spill_dir" || return 1
  render_sql "$csv" "$out_tmp" "$rendered_sql" "$spill_dir" || return 1

  local sql_text
  sql_text="$(<"$rendered_sql")" || return 1
  rm -f "$rendered_sql"

  local duckdb_cmd=("$DUCKDB_BIN" -unsigned -c "$sql_text")
  if [[ "$NUMACTL" == "1" ]]; then
    duckdb_cmd=("$NUMACTL_BIN" "--interleave=$NUMA_NODES" "${duckdb_cmd[@]}")
  fi

  set +e
  "$TIME_BIN" -f "elapsed_sec=%e cpu_pct=%P max_rss_kb=%M" \
    "${duckdb_cmd[@]}" >>"$LOG_FILE" 2>&1
  local rc=$?
  set -e

  rm -rf -- "$spill_dir"
  if [[ $rc -ne 0 ]]; then
    log "FAIL ${table} (rc=${rc})"
    rm -f "$out_tmp"
    return $rc
  fi

  if [[ ! -f "$out_tmp" ]]; then
    log "FAIL ${table}: expected output not found: ${out_tmp}"
    return 2
  fi

  #############################################################################
  # Final output
  #############################################################################

  mv -f "$out_tmp" "$out" || { log "FAIL ${table}: could not install output"; return 1; }
  log "DONE  ${table} -> ${out}"
}

###############################################################################
# Run-configuration logging
###############################################################################

log "Starting TriNetX CSV formatting"
log "Input:  ${IN_DIR}"
log "Output: ${OUT_DIR}"
log "SQL:    ${SQL_FILE}"
log "Log:    ${LOG_FILE}"
log "Temp:   ${TMPDIR}"
log "Tables: ${TABLE_LIST[*]}"
log "Threads: ${THREADS}, Memory: ${MEMORY_LIMIT}, Jobs: ${JOBS}, Numactl: ${NUMACTL}"
log "Optimizations: explicit CSV schemas, no format-time global ORDER BY"
log "----"

###############################################################################
# Processing
###############################################################################

fail=0

if [[ "$JOBS" -le 1 ]]; then
  for t in "${TABLE_LIST[@]}"; do
    run_table "$t" || fail=1
  done
else
  running=0
  pids=()

  for t in "${TABLE_LIST[@]}"; do
    run_table "$t" &
    pids+=("$!")
    ((running+=1))

    if (( running >= JOBS )); then
      wait "${pids[0]}" || fail=1
      pids=("${pids[@]:1}")
      ((running-=1))
    fi
  done

  for pid in "${pids[@]}"; do
    wait "$pid" || fail=1
  done
fi

if [[ $fail -ne 0 ]]; then
  log "ERROR: one or more tables failed"
  exit 1
fi

###############################################################################
# Final log
###############################################################################

end_epoch="$(date +%s)"
elapsed="$((end_epoch - start_epoch))"

log "TriNetX CSV formatting completed successfully"
log "Final output: $OUT_DIR"
log "$(printf 'Total elapsed: %dh %dm %ds' "$((elapsed/3600))" "$(((elapsed%3600)/60))" "$((elapsed%60))")"
