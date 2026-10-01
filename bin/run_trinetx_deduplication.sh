#!/usr/bin/env bash
set -euo pipefail

###############################################################################
# Initialization
###############################################################################

# Applies TriNetX encounter and clinical-record deduplication rules.
[[ $# -eq 0 ]] || { echo "This wrapper accepts no command-line arguments; run it through Nextflow." >&2; exit 2; }

NUMACTL_BIN="${NUMACTL_BIN:?Set NUMACTL_BIN through Nextflow}"
NUMA_NODES="${NUMA_NODES?Set NUMA_NODES through Nextflow}"
PYTHON_BIN="${PYTHON_BIN:?Set PYTHON_BIN through Nextflow}"
TIME_BIN="${TIME_BIN:?Set TIME_BIN through Nextflow}"

RENDERER_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
TNX_DIR="${TNX_DIR:?Set TNX_DIR through Nextflow}"
DUPCHECK_DB="$TNX_DIR/trinetx_duplicate_check.duckdb"
DB_FILE="$TNX_DIR/deduplication.duckdb"
SQL_FILE="${SQL_FILE:?Set SQL_FILE through Nextflow}"
DEDUPLICATION_PLAN_JSON="${DEDUPLICATION_PLAN_JSON:?Set DEDUPLICATION_PLAN_JSON through Nextflow}"
LOG_DIR="${LOG_DIR:?Set LOG_DIR through Nextflow}"
TEMP_BASE="${TEMP_BASE:?Set TEMP_BASE through Nextflow}"
DUCKDB_BIN="${DUCKDB_BIN:?Set DUCKDB_BIN through Nextflow}"

COUNT_CONSOLIDATION_THREADS="${COUNT_CONSOLIDATION_THREADS:?Set COUNT_CONSOLIDATION_THREADS through Nextflow}"
COUNT_CONSOLIDATION_MEM_LIMIT="${COUNT_CONSOLIDATION_MEM_LIMIT:?Set COUNT_CONSOLIDATION_MEM_LIMIT through Nextflow}"
COUNT_CONSOLIDATION_MAX_TEMP_SIZE="${COUNT_CONSOLIDATION_MAX_TEMP_SIZE:?Set COUNT_CONSOLIDATION_MAX_TEMP_SIZE through Nextflow}"
LAB_COUNT_THREADS="${LAB_COUNT_THREADS:?Set LAB_COUNT_THREADS through Nextflow}"
LAB_COUNT_MEM_LIMIT="${LAB_COUNT_MEM_LIMIT:?Set LAB_COUNT_MEM_LIMIT through Nextflow}"
LAB_COUNT_MAX_TEMP_SIZE="${LAB_COUNT_MAX_TEMP_SIZE:?Set LAB_COUNT_MAX_TEMP_SIZE through Nextflow}"
PROCEDURE_COUNT_THREADS="${PROCEDURE_COUNT_THREADS:?Set PROCEDURE_COUNT_THREADS through Nextflow}"
PROCEDURE_COUNT_MEM_LIMIT="${PROCEDURE_COUNT_MEM_LIMIT:?Set PROCEDURE_COUNT_MEM_LIMIT through Nextflow}"
PROCEDURE_COUNT_MAX_TEMP_SIZE="${PROCEDURE_COUNT_MAX_TEMP_SIZE:?Set PROCEDURE_COUNT_MAX_TEMP_SIZE through Nextflow}"
DIAGNOSIS_COUNT_THREADS="${DIAGNOSIS_COUNT_THREADS:?Set DIAGNOSIS_COUNT_THREADS through Nextflow}"
DIAGNOSIS_COUNT_MEM_LIMIT="${DIAGNOSIS_COUNT_MEM_LIMIT:?Set DIAGNOSIS_COUNT_MEM_LIMIT through Nextflow}"
DIAGNOSIS_COUNT_MAX_TEMP_SIZE="${DIAGNOSIS_COUNT_MAX_TEMP_SIZE:?Set DIAGNOSIS_COUNT_MAX_TEMP_SIZE through Nextflow}"
VITALS_COUNT_THREADS="${VITALS_COUNT_THREADS:?Set VITALS_COUNT_THREADS through Nextflow}"
VITALS_COUNT_MEM_LIMIT="${VITALS_COUNT_MEM_LIMIT:?Set VITALS_COUNT_MEM_LIMIT through Nextflow}"
VITALS_COUNT_MAX_TEMP_SIZE="${VITALS_COUNT_MAX_TEMP_SIZE:?Set VITALS_COUNT_MAX_TEMP_SIZE through Nextflow}"
MEDICATION_COUNT_THREADS="${MEDICATION_COUNT_THREADS:?Set MEDICATION_COUNT_THREADS through Nextflow}"
MEDICATION_COUNT_MEM_LIMIT="${MEDICATION_COUNT_MEM_LIMIT:?Set MEDICATION_COUNT_MEM_LIMIT through Nextflow}"
MEDICATION_COUNT_MAX_TEMP_SIZE="${MEDICATION_COUNT_MAX_TEMP_SIZE:?Set MEDICATION_COUNT_MAX_TEMP_SIZE through Nextflow}"
PREP_THREADS="${PREP_THREADS:?Set PREP_THREADS through Nextflow}"
PREP_MEM_LIMIT="${PREP_MEM_LIMIT:?Set PREP_MEM_LIMIT through Nextflow}"
PREP_MAX_TEMP_SIZE="${PREP_MAX_TEMP_SIZE:?Set PREP_MAX_TEMP_SIZE through Nextflow}"
MAP_THREADS="${MAP_THREADS:?Set MAP_THREADS through Nextflow}"
MAP_MEM_LIMIT="${MAP_MEM_LIMIT:?Set MAP_MEM_LIMIT through Nextflow}"
MAP_MAX_TEMP_SIZE="${MAP_MAX_TEMP_SIZE:?Set MAP_MAX_TEMP_SIZE through Nextflow}"
DOMAIN_SMALL_THREADS="${DOMAIN_SMALL_THREADS:?Set DOMAIN_SMALL_THREADS through Nextflow}"
DOMAIN_SMALL_MEM_LIMIT="${DOMAIN_SMALL_MEM_LIMIT:?Set DOMAIN_SMALL_MEM_LIMIT through Nextflow}"
DOMAIN_SMALL_MAX_TEMP_SIZE="${DOMAIN_SMALL_MAX_TEMP_SIZE:?Set DOMAIN_SMALL_MAX_TEMP_SIZE through Nextflow}"
DOMAIN_LARGE_THREADS="${DOMAIN_LARGE_THREADS:?Set DOMAIN_LARGE_THREADS through Nextflow}"
DOMAIN_LARGE_MEM_LIMIT="${DOMAIN_LARGE_MEM_LIMIT:?Set DOMAIN_LARGE_MEM_LIMIT through Nextflow}"
DOMAIN_LARGE_MAX_TEMP_SIZE="${DOMAIN_LARGE_MAX_TEMP_SIZE:?Set DOMAIN_LARGE_MAX_TEMP_SIZE through Nextflow}"
MERGE_THREADS="${MERGE_THREADS:?Set MERGE_THREADS through Nextflow}"
MERGE_MEM_LIMIT="${MERGE_MEM_LIMIT:?Set MERGE_MEM_LIMIT through Nextflow}"
MERGE_MAX_TEMP_SIZE="${MERGE_MAX_TEMP_SIZE:?Set MERGE_MAX_TEMP_SIZE through Nextflow}"
FINALIZE_THREADS="${FINALIZE_THREADS:?Set FINALIZE_THREADS through Nextflow}"
FINALIZE_MEM_LIMIT="${FINALIZE_MEM_LIMIT:?Set FINALIZE_MEM_LIMIT through Nextflow}"
FINALIZE_MAX_TEMP_SIZE="${FINALIZE_MAX_TEMP_SIZE:?Set FINALIZE_MAX_TEMP_SIZE through Nextflow}"
COUNT_PARALLEL_JOBS="${COUNT_PARALLEL_JOBS:?Set COUNT_PARALLEL_JOBS through Nextflow}"
DOMAIN_PARALLEL_JOBS="${DOMAIN_PARALLEL_JOBS:?Set DOMAIN_PARALLEL_JOBS through Nextflow}"
NUMACTL="${NUMACTL:?Set NUMACTL through Nextflow}"

DUPLICATE_COUNT_SCHEDULE="lab:${LAB_COUNT_THREADS}:${LAB_COUNT_MEM_LIMIT},procedure:${PROCEDURE_COUNT_THREADS}:${PROCEDURE_COUNT_MEM_LIMIT};diagnosis:${DIAGNOSIS_COUNT_THREADS}:${DIAGNOSIS_COUNT_MEM_LIMIT},vitals:${VITALS_COUNT_THREADS}:${VITALS_COUNT_MEM_LIMIT};medication:${MEDICATION_COUNT_THREADS}:${MEDICATION_COUNT_MEM_LIMIT}"
if [[ "$COUNT_PARALLEL_JOBS" == "1" ]]; then
  DUPLICATE_COUNT_SCHEDULE="${DUPLICATE_COUNT_SCHEDULE//,/;}"
fi

STAMP="$(date +%F_%H%M%S)"
START_EPOCH="$(date +%s)"
RUN_ROOT="$TEMP_BASE/run_${STAMP}_$$"
PHASE_SQL_DIR="$RUN_ROOT/rendered_sql"
DUCKDB_TEMP_DIR="$RUN_ROOT/duckdb_temp"
WORKDIR="$RUN_ROOT/work"
DOMAIN_DB_DIR="$RUN_ROOT/domain_dbs"
DUPLICATE_COUNT_DB_DIR="$RUN_ROOT/duplicate_count_dbs"
STAGE_DB="$RUN_ROOT/dedup_stage.duckdb"
WORK_DB_FILE="${DB_FILE}.tmp"
LOG_FILE="$LOG_DIR/trinetx_deduplication_${STAMP}.log"

log() {
  local ts
  ts=$(date --iso-8601=seconds)
  printf '[%s] %s\n' "$ts" "$*" | tee -a "$LOG_FILE"
}

dir_bytes() {
  local path=$1
  if [[ -e "$path" ]]; then
    du -sb "$path" | awk '{print $1}'
  else
    echo 0
  fi
}

file_bytes() {
  local path=$1
  if [[ -f "$path" ]]; then
    stat -c '%s' "$path"
  else
    echo 0
  fi
}

gb_from_kb() {
  local kb=${1:-0}
  awk -v kb="$kb" 'BEGIN {printf "%.2f", kb / 1024 / 1024}'
}

validate_positive_int() {
  local name=$1
  local value=$2
  if ! [[ "$value" =~ ^[1-9][0-9]*$ ]]; then
    echo "$name must be a positive integer, got: $value" >&2
    exit 2
  fi
}

validate_inputs() {
  for pair in \
    "COUNT_CONSOLIDATION_THREADS:$COUNT_CONSOLIDATION_THREADS" \
    "PREP_THREADS:$PREP_THREADS" \
    "MAP_THREADS:$MAP_THREADS" \
    "DOMAIN_SMALL_THREADS:$DOMAIN_SMALL_THREADS" \
    "DOMAIN_LARGE_THREADS:$DOMAIN_LARGE_THREADS" \
    "MERGE_THREADS:$MERGE_THREADS" \
    "FINALIZE_THREADS:$FINALIZE_THREADS" \
    "DOMAIN_PARALLEL_JOBS:$DOMAIN_PARALLEL_JOBS"
  do
    validate_positive_int "${pair%%:*}" "${pair#*:}"
  done
  [[ -x "$DUCKDB_BIN" ]] || { echo "DuckDB binary is missing or not executable: $DUCKDB_BIN" >&2; exit 2; }
  command -v "$PYTHON_BIN" >/dev/null 2>&1 || { echo "Python 3 not found" >&2; exit 2; }
  "$PYTHON_BIN" -c 'import sys; raise SystemExit(sys.version_info < (3, 10))' || { echo "Python 3.10 or newer is required: $("$PYTHON_BIN" --version 2>&1)" >&2; exit 2; }
  [[ -f "$RENDERER_ROOT/etl_sql_renderer/__main__.py" ]] || { echo "SQL renderer package not found beneath: $RENDERER_ROOT" >&2; exit 2; }
  [[ -x "$TIME_BIN" ]] || { echo "Required executable not found: $TIME_BIN" >&2; exit 2; }
  [[ -d "$TNX_DIR" ]] || { echo "Missing TNX_DIR: $TNX_DIR" >&2; exit 2; }
  [[ -f "$SQL_FILE" ]] || { echo "Missing SQL file: $SQL_FILE" >&2; exit 2; }
  [[ -f "$DUPCHECK_DB" ]] || { echo "Missing duplicate-check DB: $DUPCHECK_DB" >&2; exit 2; }
  for parquet in \
    encounter.parquet \
    lab_result.parquet \
    vitals_signs.parquet \
    medication_drug.parquet \
    medication_ingredient.parquet \
    diagnosis.parquet \
    procedure.parquet
  do
    [[ -f "$TNX_DIR/$parquet" ]] || { echo "Missing input parquet: $TNX_DIR/$parquet" >&2; exit 2; }
  done
}

domain_db_path() {
  local domain=$1
  printf '%s/%s.duckdb' "$DOMAIN_DB_DIR" "$domain"
}

duplicate_count_db_path() {
  printf '%s/%s.duckdb' "$DUPLICATE_COUNT_DB_DIR" "$1"
}

domain_tuning() {
  local domain=$1
  case "$domain" in
    lab_result|medication_ingredient)
      printf '%s %s' "$DOMAIN_LARGE_THREADS" "$DOMAIN_LARGE_MEM_LIMIT"
      ;;
    *)
      printf '%s %s' "$DOMAIN_SMALL_THREADS" "$DOMAIN_SMALL_MEM_LIMIT"
      ;;
  esac
}

render_sql() {
  local phase=$1
  local out_sql=$2
  local phase_temp_dir=$3
  local threads=$4
  local mem_limit=$5
  local selector=${6:-}
  local spill_name
  case "$phase" in
    duplicate_counts) spill_name="${selector^^}_COUNT_MAX_TEMP_SIZE" ;;
    consolidate|type3_map) spill_name=COUNT_CONSOLIDATION_MAX_TEMP_SIZE ;;
    domain)
      case "$selector" in
        lab_result|medication_ingredient) spill_name=DOMAIN_LARGE_MAX_TEMP_SIZE ;;
        *) spill_name=DOMAIN_SMALL_MAX_TEMP_SIZE ;;
      esac ;;
    *) spill_name="${phase^^}_MAX_TEMP_SIZE" ;;
  esac
  local domain=lab_result
  local duplicate_count=lab
  case "$phase" in
    duplicate_counts) duplicate_count=$selector ;;
    domain|merge) domain=$selector ;;
  esac
  local domain_db
  domain_db=$(domain_db_path "$domain")

  PYTHONPATH="$RENDERER_ROOT${PYTHONPATH:+:$PYTHONPATH}" \
    "$PYTHON_BIN" -m etl_sql_renderer deduplication \
    --template "$SQL_FILE" \
    --output "$out_sql" \
    --phase "$phase" \
    --threads "$threads" \
    --memory-limit "$mem_limit" \
    --max-temp-size "${!spill_name}" \
    --temp-dir "$phase_temp_dir" \
    --tnx-dir "$TNX_DIR" \
    --duplicate-check-db "$DUPCHECK_DB" \
    --stage-db "$STAGE_DB" \
    --domain "$domain" \
    --domain-db "$domain_db" \
    --duplicate-count-domain "$duplicate_count" \
    --lab-count-db "$(duplicate_count_db_path lab)" \
    --procedure-count-db "$(duplicate_count_db_path procedure)" \
    --diagnosis-count-db "$(duplicate_count_db_path diagnosis)" \
    --vitals-count-db "$(duplicate_count_db_path vitals)" \
    --medication-count-db "$(duplicate_count_db_path medication)" \
    --execution-plan-json "$EXECUTION_PLAN_JSON"
}

run_duckdb_phase() {
  local phase=$1
  local db_path=$2
  local sql_path=$3
  local log_path=$4
  local extra_db_path=${5:-}

  local start_epoch cmd_status time_output run_output phase_temp_dir
  time_output="$log_path.time"
  run_output="$log_path.out"
  phase_temp_dir="$DUCKDB_TEMP_DIR/$phase"
  mkdir -p "$phase_temp_dir"
  start_epoch=$(date +%s)
  : > "$run_output"
  : > "$time_output"

  log "Starting phase=$phase db=$db_path sql=$sql_path"

  local -a duckdb_cmd=("$DUCKDB_BIN" "$db_path" -bail -f "$sql_path")
  if [[ "$NUMACTL" == "1" ]]; then
    duckdb_cmd=("$NUMACTL_BIN" "--interleave=$NUMA_NODES" "${duckdb_cmd[@]}")
  fi

  set +e
  "$TIME_BIN" -o "$time_output" -f 'elapsed_sec=%e cpu_pct=%P max_rss_kb=%M' \
    "${duckdb_cmd[@]}" </dev/null >"$run_output" 2>&1
  cmd_status=$?
  set -e

  local elapsed elapsed_sec cpu_pct max_rss_kb max_rss_gb temp_bytes primary_db_bytes work_db_bytes extra_db_bytes
  elapsed=$(($(date +%s) - start_epoch))
  elapsed_sec=$(tr ' ' '\n' < "$time_output" | awk -F= '/^elapsed_sec=/ {print $2}' | tail -n 1)
  cpu_pct=$(tr ' ' '\n' < "$time_output" | awk -F= '/^cpu_pct=/ {print $2}' | tail -n 1)
  max_rss_kb=$(tr ' ' '\n' < "$time_output" | awk -F= '/^max_rss_kb=/ {print $2}' | tail -n 1)
  max_rss_gb=$(gb_from_kb "${max_rss_kb:-0}")
  temp_bytes=$(dir_bytes "$phase_temp_dir")
  primary_db_bytes=$(file_bytes "$db_path")
  work_db_bytes=$(file_bytes "$WORK_DB_FILE")
  if [[ -n "$extra_db_path" ]]; then
    extra_db_bytes=$(file_bytes "$extra_db_path")
  else
    extra_db_bytes=0
  fi

  if [[ "$cmd_status" -ne 0 ]]; then
    {
      echo "----- DuckDB error output: phase=$phase -----"
      cat "$run_output"
      echo "----- End DuckDB error output: phase=$phase -----"
    } >> "$LOG_FILE"
    log "FAILED phase=$phase exit_code=$cmd_status elapsed_sec=${elapsed_sec:-$elapsed} cpu_pct=${cpu_pct:-na} max_rss_gb=$max_rss_gb temp_bytes=$temp_bytes primary_db_bytes=$primary_db_bytes work_db_bytes=$work_db_bytes extra_db_bytes=$extra_db_bytes"
    return "$cmd_status"
  fi

  log "Completed phase=$phase elapsed_sec=${elapsed_sec:-$elapsed} cpu_pct=${cpu_pct:-na} max_rss_gb=$max_rss_gb temp_bytes=$temp_bytes primary_db_bytes=$primary_db_bytes work_db_bytes=$work_db_bytes extra_db_bytes=$extra_db_bytes"
}

run_one_duplicate_count() {
  local duplicate_count=$1 threads=$2 mem_limit=$3
  local db sql
  db=$(duplicate_count_db_path "$duplicate_count")
  sql="$PHASE_SQL_DIR/duplicate_counts_${duplicate_count}.sql"
  rm -f "$db" "$db.wal"
  render_sql duplicate_counts "$sql" "$DUCKDB_TEMP_DIR/duplicate_counts_$duplicate_count" "$threads" "$mem_limit" "$duplicate_count"
  run_duckdb_phase "duplicate_counts_$duplicate_count" "$db" "$sql" "$WORKDIR/duplicate_counts_$duplicate_count"
}

run_duplicate_counts() {
  local -a pids
  log "Starting duplicate-count wave: lab=$LAB_COUNT_THREADS/$LAB_COUNT_MEM_LIMIT procedure=$PROCEDURE_COUNT_THREADS/$PROCEDURE_COUNT_MEM_LIMIT"
  run_one_duplicate_count lab "$LAB_COUNT_THREADS" "$LAB_COUNT_MEM_LIMIT" & pids+=("$!")
  if [[ "$COUNT_PARALLEL_JOBS" == "1" ]]; then
    wait_wave "${pids[@]}"
    pids=()
  fi
  run_one_duplicate_count procedure "$PROCEDURE_COUNT_THREADS" "$PROCEDURE_COUNT_MEM_LIMIT" & pids+=("$!")
  wait_wave "${pids[@]}"

  pids=()
  log "Starting duplicate-count wave: diagnosis=$DIAGNOSIS_COUNT_THREADS/$DIAGNOSIS_COUNT_MEM_LIMIT vitals=$VITALS_COUNT_THREADS/$VITALS_COUNT_MEM_LIMIT"
  run_one_duplicate_count diagnosis "$DIAGNOSIS_COUNT_THREADS" "$DIAGNOSIS_COUNT_MEM_LIMIT" & pids+=("$!")
  if [[ "$COUNT_PARALLEL_JOBS" == "1" ]]; then
    wait_wave "${pids[@]}"
    pids=()
  fi
  run_one_duplicate_count vitals "$VITALS_COUNT_THREADS" "$VITALS_COUNT_MEM_LIMIT" & pids+=("$!")
  wait_wave "${pids[@]}"

  log "Starting serial medication duplicate counts: $MEDICATION_COUNT_THREADS/$MEDICATION_COUNT_MEM_LIMIT"
  run_one_duplicate_count medication "$MEDICATION_COUNT_THREADS" "$MEDICATION_COUNT_MEM_LIMIT"
}

run_type3_map() {
  local sql="$PHASE_SQL_DIR/00_type3_map.sql"
  render_sql type3_map "$sql" "$DUCKDB_TEMP_DIR/type3_map" \
    "$COUNT_CONSOLIDATION_THREADS" "$COUNT_CONSOLIDATION_MEM_LIMIT"
  run_duckdb_phase type3_map "$STAGE_DB" "$sql" "$WORKDIR/00_type3_map"
}

run_consolidate_duplicate_counts() {
  local sql="$PHASE_SQL_DIR/00_consolidate_duplicate_counts.sql"
  render_sql consolidate "$sql" "$DUCKDB_TEMP_DIR/consolidate_duplicate_counts" "$COUNT_CONSOLIDATION_THREADS" "$COUNT_CONSOLIDATION_MEM_LIMIT"
  run_duckdb_phase consolidate_duplicate_counts "$STAGE_DB" "$sql" "$WORKDIR/00_consolidate_duplicate_counts"
}

run_prep() {
  local sql="$PHASE_SQL_DIR/00_prep.sql"
  render_sql prep "$sql" "$DUCKDB_TEMP_DIR/prep" "$PREP_THREADS" "$PREP_MEM_LIMIT"
  run_duckdb_phase prep "$WORK_DB_FILE" "$sql" "$WORKDIR/00_prep"
}

run_map() {
  local sql="$PHASE_SQL_DIR/10_map.sql"
  render_sql map "$sql" "$DUCKDB_TEMP_DIR/map" "$MAP_THREADS" "$MAP_MEM_LIMIT"
  run_duckdb_phase map "$WORK_DB_FILE" "$sql" "$WORKDIR/10_map"
}

run_one_domain() {
  local domain=$1
  local tuning threads mem_limit domain_db sql
  tuning=$(domain_tuning "$domain")
  threads=${tuning%% *}
  mem_limit=${tuning#* }
  domain_db=$(domain_db_path "$domain")
  sql="$PHASE_SQL_DIR/domain_${domain}.sql"
  rm -f "$domain_db" "$domain_db.wal"
  render_sql domain "$sql" "$DUCKDB_TEMP_DIR/domain_$domain" "$threads" "$mem_limit" "$domain"
  run_duckdb_phase "domain_$domain" "$domain_db" "$sql" "$WORKDIR/domain_$domain"
}

wait_wave() {
  local -a pids=("$@")
  local pid failed=0
  for pid in "${pids[@]}"; do
    if ! wait "$pid"; then
      failed=1
    fi
  done
  return "$failed"
}

run_domain_group_parallel() {
  local -a domains=("$@")
  local -a wave=()
  local domain
  for domain in "${domains[@]}"; do
    log "Queueing domain worker: $domain"
    run_one_domain "$domain" &
    wave+=("$!")
    if (( ${#wave[@]} >= DOMAIN_PARALLEL_JOBS )); then
      wait_wave "${wave[@]}" || return 1
      wave=()
    fi
  done
  if (( ${#wave[@]} > 0 )); then
    wait_wave "${wave[@]}" || return 1
  fi
}

run_domains() {
  local -a small_domains=(procedure medication_drug diagnosis vitals)
  local -a large_domains=(lab_result medication_ingredient)
  log "Starting domain workers: small=(${small_domains[*]}) large=(${large_domains[*]}) parallel_jobs=$DOMAIN_PARALLEL_JOBS"
  run_domain_group_parallel "${small_domains[@]}"
  local domain
  for domain in "${large_domains[@]}"; do
    log "Starting large-domain worker serially: $domain"
    run_one_domain "$domain"
  done
  log "All domain workers completed"
}

merge_one_domain() {
  local domain=$1
  local domain_db sql
  domain_db=$(domain_db_path "$domain")
  [[ -f "$domain_db" ]] || { echo "Missing domain DB for merge: $domain_db" >&2; exit 2; }
  sql="$PHASE_SQL_DIR/merge_${domain}.sql"
  render_sql merge "$sql" "$DUCKDB_TEMP_DIR/merge_$domain" "$MERGE_THREADS" "$MERGE_MEM_LIMIT" "$domain"
  run_duckdb_phase "merge_$domain" "$WORK_DB_FILE" "$sql" "$WORKDIR/merge_$domain" "$domain_db"
}

run_merge() {
  local -a all_domains=(procedure medication_drug diagnosis vitals lab_result medication_ingredient)
  log "Starting serial Step 3 domain merges: ${all_domains[*]}"
  local domain
  for domain in "${all_domains[@]}"; do
    merge_one_domain "$domain"
  done
  log "All requested Step 3 domain merges completed"
}

run_finalize() {
  local sql="$PHASE_SQL_DIR/99_finalize.sql"
  render_sql finalize "$sql" "$DUCKDB_TEMP_DIR/finalize" "$FINALIZE_THREADS" "$FINALIZE_MEM_LIMIT"
  run_duckdb_phase finalize "$WORK_DB_FILE" "$sql" "$WORKDIR/99_finalize"
}

log_validation_metrics() {
  log "Final deduplication validation metrics:"
  "${query_cmd[@]}" -readonly "$WORK_DB_FILE" -box -c "
SELECT step, metric, metric_value
FROM dedup.deduplication_validation_metrics
ORDER BY
  CASE step
    WHEN 'step_1' THEN 1
    WHEN 'step_2' THEN 2
    WHEN 'step_3' THEN 3
    WHEN 'step_4' THEN 4
    WHEN 'final' THEN 5
    ELSE 99
  END,
  metric;
" 2>&1 | tee -a "$LOG_FILE"
}

validate_run_root() {
  if [[ -z "$RUN_ROOT" || "$RUN_ROOT" == "/" || "$RUN_ROOT" == "$TEMP_BASE" || "$RUN_ROOT" != "$TEMP_BASE"/run_* ]]; then
    echo "Refusing to remove suspicious RUN_ROOT: $RUN_ROOT" >&2
    return 2
  fi
}

cleanup() {
  local status=$?
  trap - EXIT INT TERM HUP
  rm -f "$WORK_DB_FILE" "$WORK_DB_FILE.wal"
  rm -rf "$RUN_ROOT"
  exit "$status"
}

###############################################################################
# Working directories and cleanup
###############################################################################

validate_run_root
rm -rf "$RUN_ROOT"
rm -f "$WORK_DB_FILE" "$WORK_DB_FILE.wal"
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP
mkdir -p "$LOG_DIR" "$PHASE_SQL_DIR" "$DUCKDB_TEMP_DIR" "$WORKDIR" "$DOMAIN_DB_DIR" "$DUPLICATE_COUNT_DB_DIR" "$(dirname "$DB_FILE")" "$(dirname "$STAGE_DB")" "$TEMP_BASE"

# Resource settings for metadata queries and checkpoints outside rendered SQL.
query_cmd=("$DUCKDB_BIN" -cmd "SET threads = $FINALIZE_THREADS;
SET memory_limit = '$FINALIZE_MEM_LIMIT';
SET max_temp_directory_size = '$FINALIZE_MAX_TEMP_SIZE';
SET temp_directory = '${DUCKDB_TEMP_DIR//\'/\'\'}';")
if [[ "$NUMACTL" == "1" ]]; then
  query_cmd=("$NUMACTL_BIN" "--interleave=$NUMA_NODES" "${query_cmd[@]}")
fi

###############################################################################
# Input and requirement validation
###############################################################################

validate_inputs
TYPE_3_GROUP_COUNT="$("$DUCKDB_BIN" -readonly "$DUPCHECK_DB" -noheader -csv -c \
  'SELECT COUNT(*) FROM dupcheck.type_3_duplicate_groups' </dev/null)"
[[ "$TYPE_3_GROUP_COUNT" =~ ^[0-9]+$ ]] || { echo "Invalid Type 3 group count: $TYPE_3_GROUP_COUNT" >&2; exit 1; }
TYPE_2_CANDIDATE_COUNT="$("$DUCKDB_BIN" -readonly "$DUPCHECK_DB" -noheader -csv -c \
  'SELECT COUNT(*) FROM dupcheck.type_2_unique_duplicate_encounters' </dev/null)"
[[ "$TYPE_2_CANDIDATE_COUNT" =~ ^[0-9]+$ ]] || { echo "Invalid Type 2 candidate count: $TYPE_2_CANDIDATE_COUNT" >&2; exit 1; }
EXECUTION_PLAN_JSON="$(PYTHONPATH="$RENDERER_ROOT${PYTHONPATH:+:$PYTHONPATH}" \
  "$PYTHON_BIN" -c 'import json, sys; from etl_config_resolver.deduplication.plan import resolve_execution; print(json.dumps(resolve_execution(json.loads(sys.argv[3]), int(sys.argv[1]), int(sys.argv[2])), separators=(",", ":")))' \
  "$TYPE_3_GROUP_COUNT" "$TYPE_2_CANDIDATE_COUNT" "$DEDUPLICATION_PLAN_JSON")"
mapfile -t ACTION_FLAGS < <("$PYTHON_BIN" -c \
  'import json,sys; p=json.loads(sys.argv[1]); print(int(p["run_count_workers"])); print(int(p["type_3_reassign"])); print(int(p["bypass"])); print(int(p["type_2_counts"]))' \
  "$EXECUTION_PLAN_JSON")
RUN_COUNT_WORKERS="${ACTION_FLAGS[0]}"
RUN_TYPE3_MAP="${ACTION_FLAGS[1]}"
BYPASS="${ACTION_FLAGS[2]}"
RUN_TYPE2="${ACTION_FLAGS[3]}"

###############################################################################
# Execution staging
###############################################################################

# SQL rendering and command construction occur within each processing phase.

###############################################################################
# Run-configuration logging
###############################################################################

{
  echo "== TriNetX deduplication =="
  echo "START                    : $(date --iso-8601=seconds)"
  echo "DUCKDB                   : $DUCKDB_BIN"
  echo "SQL_FILE                 : $SQL_FILE"
  echo "TNX_DIR                  : $TNX_DIR"
  echo "DUPCHECK_DB              : $DUPCHECK_DB"
  echo "DB_FILE                  : $DB_FILE"
  echo "WORK_DB_FILE             : $WORK_DB_FILE"
  echo "DOMAIN_DB_DIR            : $DOMAIN_DB_DIR"
  echo "DUPLICATE_COUNT_DB_DIR   : $DUPLICATE_COUNT_DB_DIR"
  echo "DUPLICATE_COUNT_SCHEDULE : $DUPLICATE_COUNT_SCHEDULE"
  echo "DEDUPLICATION_PLAN       : $DEDUPLICATION_PLAN_JSON"
  echo "TYPE_3_GROUP_COUNT       : $TYPE_3_GROUP_COUNT"
  echo "TYPE_2_CANDIDATE_COUNT   : $TYPE_2_CANDIDATE_COUNT"
  echo "POLICY_EXECUTION         : $EXECUTION_PLAN_JSON"
  echo "COUNT_CONSOLIDATION      : $COUNT_CONSOLIDATION_THREADS / $COUNT_CONSOLIDATION_MEM_LIMIT"
  echo "PREP_THREADS/MEM         : $PREP_THREADS / $PREP_MEM_LIMIT"
  echo "MAP_THREADS/MEM          : $MAP_THREADS / $MAP_MEM_LIMIT"
  echo "DOMAIN_SMALL_THREADS/MEM : $DOMAIN_SMALL_THREADS / $DOMAIN_SMALL_MEM_LIMIT"
  echo "DOMAIN_LARGE_THREADS/MEM : $DOMAIN_LARGE_THREADS / $DOMAIN_LARGE_MEM_LIMIT"
  echo "DOMAIN_PARALLEL_JOBS     : $DOMAIN_PARALLEL_JOBS"
  echo "MERGE_THREADS/MEM        : $MERGE_THREADS / $MERGE_MEM_LIMIT"
  echo "FINALIZE_THREADS/MEM     : $FINALIZE_THREADS / $FINALIZE_MEM_LIMIT"
  echo "TEMP_BASE                : $TEMP_BASE"
  echo "RUN_ROOT                 : $RUN_ROOT"
  echo "LOG_FILE                 : $LOG_FILE"
  echo "Disk free                :"
  df -h "$TNX_DIR" "$TEMP_BASE" 2>/dev/null || df -h "$TNX_DIR"
} | tee -a "$LOG_FILE"

###############################################################################
# Processing
###############################################################################

if [[ "$RUN_COUNT_WORKERS" == "1" ]]; then run_duplicate_counts; fi
if [[ "$RUN_TYPE3_MAP" == "1" ]]; then run_type3_map; fi
if [[ "$BYPASS" == "0" ]]; then run_consolidate_duplicate_counts; fi
run_prep
if [[ "$RUN_TYPE2" == "1" && "$BYPASS" == "0" ]]; then run_map; fi
if [[ "$RUN_TYPE2" == "1" && "$BYPASS" == "0" ]]; then
  REDATE_CANDIDATE_COUNT="$("$DUCKDB_BIN" -readonly "$STAGE_DB" -noheader -csv -c \
    'SELECT COUNT(*) FROM mapstage.redate_candidates' </dev/null)"
  [[ "$REDATE_CANDIDATE_COUNT" =~ ^[0-9]+$ ]] || { log "Invalid re-date candidate count: $REDATE_CANDIDATE_COUNT"; exit 1; }
  EXECUTION_PLAN_JSON="$("$PYTHON_BIN" -c \
    'import json,sys; p=json.loads(sys.argv[1]); p["collect_redate_extrema"] = p["collect_redate_extrema"] and int(sys.argv[2]) > 0; print(json.dumps(p,separators=(",",":")))' \
    "$EXECUTION_PLAN_JSON" "$REDATE_CANDIDATE_COUNT")"
fi
run_domains
run_merge
run_finalize

###############################################################################
# Final output placement
###############################################################################

[[ -s "$WORK_DB_FILE" ]] || { log "Expected staged database was not produced: $WORK_DB_FILE"; exit 1; }
"${query_cmd[@]}" "$WORK_DB_FILE" -c "CHECKPOINT;" </dev/null >>"$LOG_FILE" 2>&1
[[ ! -e "$WORK_DB_FILE.wal" ]] || { log "Staged database WAL remains after checkpoint: $WORK_DB_FILE.wal"; exit 1; }
log_validation_metrics
mv -f "$WORK_DB_FILE" "$DB_FILE"
rm -f "$DB_FILE.wal"

###############################################################################
# Final logging
###############################################################################

END_EPOCH="$(date +%s)"
log "TriNetX deduplication completed successfully"
log "End: $(date --iso-8601=seconds)"
log "Elapsed seconds: $((END_EPOCH - START_EPOCH))"
log "Final output: $DB_FILE (bytes=$(file_bytes "$DB_FILE"))"
