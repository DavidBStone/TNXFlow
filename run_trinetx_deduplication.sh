#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat >&2 <<'USAGE'
Usage: run_trinetx_deduplication.sh [all]

Runs TriNetX deduplication with explicit steps for:
  1. row-level patient+encounter+date duplicate removal,
  2. unlinked_encounters removal,
  3. reassignment_losers domain rewriting,
  4. redated_encounters date correction.

The argument may be omitted; the only supported mode is the complete one-shot
"all" workflow.

Important environment overrides:
  DUCKDB_BIN, TNX_DIR, DUPCHECK_DB, DB_FILE, SQL_FILE, LOG_DIR
  TEMP_BASE, RUN_ROOT, NUMACTL

Duplicate-count schedule:
  lab 28/300GB + procedure 20/160GB
  diagnosis 26/250GB + vitals 22/210GB
  medication 48/460GB, then consolidation 48/460GB
  COUNT_CONSOLIDATION_THREADS=48
  COUNT_CONSOLIDATION_MEM_LIMIT=460GB

Other phase tuning:
  PREP_THREADS=16              PREP_MEM_LIMIT=460GB
  MAP_THREADS=8                MAP_MEM_LIMIT=360GB
  DOMAIN_SMALL_THREADS=4       DOMAIN_SMALL_MEM_LIMIT=160GB
  DOMAIN_LARGE_THREADS=4       DOMAIN_LARGE_MEM_LIMIT=360GB
  MERGE_THREADS=2              MERGE_MEM_LIMIT=240GB
  FINALIZE_THREADS=2           FINALIZE_MEM_LIMIT=360GB

Domain rewrite scheduling:
  DOMAIN_PARALLEL_JOBS=2

Output:
  Final self-contained deduplication DB:
    /mnt/dev/sda1/Trinetx_2025_formatted/deduplication.duckdb

Scratch:
  Duplicate-count and domain worker DBs live under RUN_ROOT and are removed
  after a successful run.
USAGE
  exit 2
}

if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
  usage
fi

MODE="${1:-all}"
[[ "$MODE" == "all" ]] || usage

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" >/dev/null 2>&1 && pwd)"
TNX_DIR="${TNX_DIR:-/mnt/dev/sda1/Trinetx_2025_formatted}"
DUPCHECK_DB="${DUPCHECK_DB:-$TNX_DIR/trinetx_duplicate_check.duckdb}"
DB_FILE="${DB_FILE:-$TNX_DIR/deduplication.duckdb}"
SQL_FILE="${SQL_FILE:-$SCRIPT_DIR/trinetx_deduplication.sql}"
LOG_DIR="${LOG_DIR:-$SCRIPT_DIR/logs}"
TEMP_BASE="${TEMP_BASE:-/mnt/dev/nvme1n1p1/tmp_duckdb_trinetx_dedup}"
DUCKDB_BIN="${DUCKDB_BIN:-/home/davidbstone_admin/.duckdb/cli/1.4.4/duckdb}"

COUNT_CONSOLIDATION_THREADS="${COUNT_CONSOLIDATION_THREADS:-48}"
COUNT_CONSOLIDATION_MEM_LIMIT="${COUNT_CONSOLIDATION_MEM_LIMIT:-460GB}"
LAB_COUNT_THREADS=28
LAB_COUNT_MEM_LIMIT=300GB
PROCEDURE_COUNT_THREADS=20
PROCEDURE_COUNT_MEM_LIMIT=160GB
DIAGNOSIS_COUNT_THREADS=26
DIAGNOSIS_COUNT_MEM_LIMIT=250GB
VITALS_COUNT_THREADS=22
VITALS_COUNT_MEM_LIMIT=210GB
MEDICATION_COUNT_THREADS=48
MEDICATION_COUNT_MEM_LIMIT=460GB
PREP_THREADS="${PREP_THREADS:-16}"
PREP_MEM_LIMIT="${PREP_MEM_LIMIT:-460GB}"
MAP_THREADS="${MAP_THREADS:-8}"
MAP_MEM_LIMIT="${MAP_MEM_LIMIT:-360GB}"
DOMAIN_SMALL_THREADS="${DOMAIN_SMALL_THREADS:-4}"
DOMAIN_SMALL_MEM_LIMIT="${DOMAIN_SMALL_MEM_LIMIT:-160GB}"
DOMAIN_LARGE_THREADS="${DOMAIN_LARGE_THREADS:-4}"
DOMAIN_LARGE_MEM_LIMIT="${DOMAIN_LARGE_MEM_LIMIT:-360GB}"
MERGE_THREADS="${MERGE_THREADS:-2}"
MERGE_MEM_LIMIT="${MERGE_MEM_LIMIT:-240GB}"
FINALIZE_THREADS="${FINALIZE_THREADS:-2}"
FINALIZE_MEM_LIMIT="${FINALIZE_MEM_LIMIT:-360GB}"
DOMAIN_PARALLEL_JOBS="${DOMAIN_PARALLEL_JOBS:-2}"
NUMACTL="${NUMACTL:-1}"

DUPLICATE_COUNT_SCHEDULE="lab:${LAB_COUNT_THREADS}:${LAB_COUNT_MEM_LIMIT},procedure:${PROCEDURE_COUNT_THREADS}:${PROCEDURE_COUNT_MEM_LIMIT};diagnosis:${DIAGNOSIS_COUNT_THREADS}:${DIAGNOSIS_COUNT_MEM_LIMIT},vitals:${VITALS_COUNT_THREADS}:${VITALS_COUNT_MEM_LIMIT};medication:${MEDICATION_COUNT_THREADS}:${MEDICATION_COUNT_MEM_LIMIT}"

STAMP="$(date +%F_%H%M%S)"
RUN_ROOT="${RUN_ROOT:-$TEMP_BASE/run_${STAMP}_$$}"
PHASE_SQL_DIR="$RUN_ROOT/rendered_sql"
DUCKDB_TEMP_DIR="$RUN_ROOT/duckdb_temp"
WORKDIR="$RUN_ROOT/work"
DOMAIN_DB_DIR="$RUN_ROOT/domain_dbs"
DUPLICATE_COUNT_DB_DIR="$RUN_ROOT/duplicate_count_dbs"
STAGE_DB="${STAGE_DB:-$RUN_ROOT/dedup_stage.duckdb}"
LOG_FILE="$LOG_DIR/trinetx_deduplication_${STAMP}.log"
MANIFEST="$RUN_ROOT/manifest.txt"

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
  local domain=lab_result
  local duplicate_count=lab
  case "$phase" in
    duplicate_counts) duplicate_count=$selector ;;
    domain|merge) domain=$selector ;;
  esac
  local domain_db
  domain_db=$(domain_db_path "$domain")

  python3 - "$SQL_FILE" "$out_sql" "$phase" "$threads" "$mem_limit" "$phase_temp_dir" \
    "$TNX_DIR" "$DUPCHECK_DB" "$domain_db" "$domain" \
    "$STAGE_DB" "$duplicate_count" \
    "$(duplicate_count_db_path lab)" "$(duplicate_count_db_path procedure)" \
    "$(duplicate_count_db_path diagnosis)" "$(duplicate_count_db_path vitals)" \
    "$(duplicate_count_db_path medication)" <<'PY_RENDER'
import re
import sys
from pathlib import Path

(
    template_path,
    out_path,
    phase,
    threads,
    mem_limit,
    temp_dir,
    tnx_dir,
    dupcheck_db,
    domain_db,
    domain_name,
    stage_db,
    duplicate_count_name,
    lab_duplicate_count_db,
    procedure_duplicate_count_db,
    diagnosis_duplicate_count_db,
    vitals_duplicate_count_db,
    medication_duplicate_count_db,
) = sys.argv[1:]

text = Path(template_path).read_text()

markers = {
    "common_end": "-- >>> COMMON END",
    "duplicate_counts_start": "-- >>> DUPLICATE COUNTS START",
    "consolidate_start": "-- >>> CONSOLIDATE START",
    "prep_start": "-- >>> PREP START",
    "map_start": "-- >>> MAP START",
    "domain_start": "-- >>> DOMAIN START",
    "merge_start": "-- >>> MERGE START",
    "finalize_start": "-- >>> FINALIZE START",
}

for marker in markers.values():
    if marker not in text:
        raise SystemExit(f"SQL template is missing marker {marker}")

common = text[: text.index(markers["common_end"]) + len(markers["common_end"])]
duplicate_counts = text[text.index(markers["duplicate_counts_start"]): text.index(markers["consolidate_start"])]
consolidate = text[text.index(markers["consolidate_start"]): text.index(markers["prep_start"])]
prep = text[text.index(markers["prep_start"]): text.index(markers["map_start"])]
map_phase = text[text.index(markers["map_start"]): text.index(markers["domain_start"])]
domain_phase = text[text.index(markers["domain_start"]): text.index(markers["merge_start"])]
merge_phase = text[text.index(markers["merge_start"]): text.index(markers["finalize_start"])]
finalize = text[text.index(markers["finalize_start"]):]

phase_map = {
    "duplicate_counts": duplicate_counts,
    "consolidate": consolidate,
    "prep": prep,
    "map": map_phase,
    "domain": domain_phase,
    "merge": merge_phase,
    "finalize": finalize,
}
if phase not in phase_map:
    raise SystemExit(f"Unknown SQL phase {phase}")

domains = {
    "lab_result": {
        "parquet": "lab_result.parquet",
        "map": "lab_result_rewrite_map",
        "dedup": "lab_result_dedup",
        "date_col": "date",
    },
    "medication_drug": {
        "parquet": "medication_drug.parquet",
        "map": "medication_drug_rewrite_map",
        "dedup": "medication_drug_dedup",
        "date_col": "start_date",
    },
    "medication_ingredient": {
        "parquet": "medication_ingredient.parquet",
        "map": "medication_ingredient_rewrite_map",
        "dedup": "medication_ingredient_dedup",
        "date_col": "start_date",
    },
    "vitals": {
        "parquet": "vitals_signs.parquet",
        "map": "vitals_rewrite_map",
        "dedup": "vitals_dedup",
        "date_col": "date",
    },
    "diagnosis": {
        "parquet": "diagnosis.parquet",
        "map": "diagnosis_rewrite_map",
        "dedup": "diagnosis_dedup",
        "date_col": "date",
    },
    "procedure": {
        "parquet": "procedure.parquet",
        "map": "procedure_rewrite_map",
        "dedup": "procedure_dedup",
        "date_col": "date",
    },
}
if domain_name not in domains:
    raise SystemExit(f"Unsupported domain {domain_name}")
domain = domains[domain_name]

duplicate_count_defs = {
    "lab": ("type_2_lab_counts", "['duplicate_group_id', 'patient_id', 'encounter_id', 'start_date', 'total_count', 'date_matched_row_count', 'lab_result_has_rows']"),
    "procedure": ("type_2_procedure_counts", "['duplicate_group_id', 'patient_id', 'encounter_id', 'start_date', 'total_count', 'date_matched_row_count', 'procedure_has_rows']"),
    "diagnosis": ("type_2_diagnosis_counts", "['duplicate_group_id', 'patient_id', 'encounter_id', 'start_date', 'total_count', 'date_matched_row_count', 'diagnosis_has_rows']"),
    "vitals": ("type_2_vitals_counts", "['duplicate_group_id', 'patient_id', 'encounter_id', 'start_date', 'total_count', 'date_matched_row_count', 'vitals_has_rows']"),
    "medication": ("type_2_medication_counts", "['duplicate_group_id', 'patient_id', 'encounter_id', 'start_date', 'total_count', 'date_matched_row_count', 'medication_drug_has_rows', 'medication_ingredient_has_rows']"),
}
if duplicate_count_name not in duplicate_count_defs:
    raise SystemExit(f"Unsupported duplicate-count domain {duplicate_count_name}")

sql = common + "\n\n" + phase_map[phase]

def sql_quote(value: str) -> str:
    return value.replace("'", "''")

def replace_one(pattern: str, replacement: str, label: str) -> None:
    global sql
    sql, count = re.subn(pattern, replacement, sql, flags=re.MULTILINE)
    if count != 1:
        raise SystemExit(f"Expected exactly 1 {label} setting in rendered SQL, found {count}")

replace_one(r"^PRAGMA\s+threads\s*=.*;$", f"PRAGMA threads = {int(threads)};", "PRAGMA threads")
replace_one(r"^PRAGMA\s+memory_limit\s*=.*;$", f"PRAGMA memory_limit = '{sql_quote(mem_limit)}';", "PRAGMA memory_limit")
replace_one(r"^PRAGMA\s+temp_directory\s*=.*;$", f"PRAGMA temp_directory = '{sql_quote(temp_dir)}';", "PRAGMA temp_directory")
replace_one(r"^SET\s+VARIABLE\s+tnx_dir\s*=.*;$", f"SET VARIABLE tnx_dir = '{sql_quote(tnx_dir)}';", "SET VARIABLE tnx_dir")

sql = sql.replace("__DUPCHECK_DB__", sql_quote(dupcheck_db))
sql = sql.replace("__STAGE_DB__", sql_quote(stage_db))
sql = sql.replace("__DOMAIN_DB__", sql_quote(domain_db))
sql = sql.replace("__DOMAIN_NAME__", domain_name)
sql = sql.replace("__DOMAIN_PARQUET__", domain["parquet"])
sql = sql.replace("__DOMAIN_MAP__", domain["map"])
sql = sql.replace("__DOMAIN_DEDUP__", domain["dedup"])
sql = sql.replace("__DOMAIN_DATE_COL__", domain["date_col"])
sql = sql.replace("__DUPLICATE_COUNT_NAME__", duplicate_count_name)
sql = sql.replace("__DUPLICATE_COUNT_TABLE__", duplicate_count_defs[duplicate_count_name][0])
sql = sql.replace("__DUPLICATE_COUNT_COLUMNS__", duplicate_count_defs[duplicate_count_name][1])
sql = sql.replace("__LAB_DUPLICATE_COUNT_DB__", sql_quote(lab_duplicate_count_db))
sql = sql.replace("__PROCEDURE_DUPLICATE_COUNT_DB__", sql_quote(procedure_duplicate_count_db))
sql = sql.replace("__DIAGNOSIS_DUPLICATE_COUNT_DB__", sql_quote(diagnosis_duplicate_count_db))
sql = sql.replace("__VITALS_DUPLICATE_COUNT_DB__", sql_quote(vitals_duplicate_count_db))
sql = sql.replace("__MEDICATION_DUPLICATE_COUNT_DB__", sql_quote(medication_duplicate_count_db))

Path(out_path).write_text(sql)
PY_RENDER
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

  set +e
  if [[ "$NUMACTL" == "1" ]] && command -v numactl >/dev/null 2>&1; then
    /usr/bin/time -o "$time_output" -f 'elapsed_sec=%e cpu_pct=%P max_rss_kb=%M' \
      numactl --interleave=all \
      "$DUCKDB_BIN" "$db_path" -bail -f "$sql_path" </dev/null >"$run_output" 2>&1
  else
    /usr/bin/time -o "$time_output" -f 'elapsed_sec=%e cpu_pct=%P max_rss_kb=%M' \
      "$DUCKDB_BIN" "$db_path" -bail -f "$sql_path" </dev/null >"$run_output" 2>&1
  fi
  cmd_status=$?
  set -e

  local elapsed elapsed_sec cpu_pct max_rss_kb max_rss_gb temp_bytes primary_db_bytes final_db_bytes extra_db_bytes
  elapsed=$(($(date +%s) - start_epoch))
  elapsed_sec=$(tr ' ' '\n' < "$time_output" | awk -F= '/^elapsed_sec=/ {print $2}' | tail -n 1)
  cpu_pct=$(tr ' ' '\n' < "$time_output" | awk -F= '/^cpu_pct=/ {print $2}' | tail -n 1)
  max_rss_kb=$(tr ' ' '\n' < "$time_output" | awk -F= '/^max_rss_kb=/ {print $2}' | tail -n 1)
  max_rss_gb=$(gb_from_kb "${max_rss_kb:-0}")
  temp_bytes=$(dir_bytes "$phase_temp_dir")
  primary_db_bytes=$(file_bytes "$db_path")
  final_db_bytes=$(file_bytes "$DB_FILE")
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
    log "FAILED phase=$phase exit_code=$cmd_status elapsed_sec=${elapsed_sec:-$elapsed} cpu_pct=${cpu_pct:-na} max_rss_gb=$max_rss_gb temp_bytes=$temp_bytes primary_db_bytes=$primary_db_bytes final_db_bytes=$final_db_bytes extra_db_bytes=$extra_db_bytes"
    return "$cmd_status"
  fi

  log "Completed phase=$phase elapsed_sec=${elapsed_sec:-$elapsed} cpu_pct=${cpu_pct:-na} max_rss_gb=$max_rss_gb temp_bytes=$temp_bytes primary_db_bytes=$primary_db_bytes final_db_bytes=$final_db_bytes extra_db_bytes=$extra_db_bytes"
}

run_one_duplicate_count() {
  local duplicate_count=$1 threads=$2 mem_limit=$3
  local db sql
  db=$(duplicate_count_db_path "$duplicate_count")
  sql="$PHASE_SQL_DIR/duplicate_counts_${duplicate_count}.sql"
  rm -f "$db" "$db.wal"
  render_sql duplicate_counts "$sql" "$DUCKDB_TEMP_DIR/duplicate_counts_$duplicate_count" "$threads" "$mem_limit" "$duplicate_count"
  run_duckdb_phase "duplicate_counts_$duplicate_count" "$db" "$sql" "$WORKDIR/duplicate_counts_$duplicate_count" "$db"
}

run_duplicate_counts() {
  local -a pids
  log "Starting duplicate-count wave: lab=$LAB_COUNT_THREADS/$LAB_COUNT_MEM_LIMIT procedure=$PROCEDURE_COUNT_THREADS/$PROCEDURE_COUNT_MEM_LIMIT"
  run_one_duplicate_count lab "$LAB_COUNT_THREADS" "$LAB_COUNT_MEM_LIMIT" & pids+=("$!")
  run_one_duplicate_count procedure "$PROCEDURE_COUNT_THREADS" "$PROCEDURE_COUNT_MEM_LIMIT" & pids+=("$!")
  wait_wave "${pids[@]}"

  pids=()
  log "Starting duplicate-count wave: diagnosis=$DIAGNOSIS_COUNT_THREADS/$DIAGNOSIS_COUNT_MEM_LIMIT vitals=$VITALS_COUNT_THREADS/$VITALS_COUNT_MEM_LIMIT"
  run_one_duplicate_count diagnosis "$DIAGNOSIS_COUNT_THREADS" "$DIAGNOSIS_COUNT_MEM_LIMIT" & pids+=("$!")
  run_one_duplicate_count vitals "$VITALS_COUNT_THREADS" "$VITALS_COUNT_MEM_LIMIT" & pids+=("$!")
  wait_wave "${pids[@]}"

  log "Starting serial medication duplicate counts: $MEDICATION_COUNT_THREADS/$MEDICATION_COUNT_MEM_LIMIT"
  run_one_duplicate_count medication "$MEDICATION_COUNT_THREADS" "$MEDICATION_COUNT_MEM_LIMIT"
}

run_consolidate_duplicate_counts() {
  local sql="$PHASE_SQL_DIR/00_consolidate_duplicate_counts.sql"
  render_sql consolidate "$sql" "$DUCKDB_TEMP_DIR/consolidate_duplicate_counts" "$COUNT_CONSOLIDATION_THREADS" "$COUNT_CONSOLIDATION_MEM_LIMIT"
  run_duckdb_phase consolidate_duplicate_counts "$STAGE_DB" "$sql" "$WORKDIR/00_consolidate_duplicate_counts"
}

run_prep() {
  local sql="$PHASE_SQL_DIR/00_prep.sql"
  render_sql prep "$sql" "$DUCKDB_TEMP_DIR/prep" "$PREP_THREADS" "$PREP_MEM_LIMIT"
  run_duckdb_phase prep "$DB_FILE" "$sql" "$WORKDIR/00_prep"
}

run_map() {
  local sql="$PHASE_SQL_DIR/10_map.sql"
  render_sql map "$sql" "$DUCKDB_TEMP_DIR/map" "$MAP_THREADS" "$MAP_MEM_LIMIT"
  run_duckdb_phase map "$DB_FILE" "$sql" "$WORKDIR/10_map"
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
  run_duckdb_phase "domain_$domain" "$domain_db" "$sql" "$WORKDIR/domain_$domain" "$domain_db"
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
    log "Queueing domain rewrite: $domain"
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
  log "Starting Step 3 domain rewrites: small=(${small_domains[*]:-}) large=(${large_domains[*]:-}) parallel_jobs=$DOMAIN_PARALLEL_JOBS"
  if (( ${#small_domains[@]} > 0 )); then
    run_domain_group_parallel "${small_domains[@]}"
  fi
  local domain
  for domain in "${large_domains[@]}"; do
    log "Starting large-domain rewrite serially: $domain"
    run_one_domain "$domain"
  done
  log "All requested Step 3 domain rewrites completed"
}

merge_one_domain() {
  local domain=$1
  local domain_db sql
  domain_db=$(domain_db_path "$domain")
  [[ -f "$domain_db" ]] || { echo "Missing domain DB for merge: $domain_db" >&2; exit 2; }
  sql="$PHASE_SQL_DIR/merge_${domain}.sql"
  render_sql merge "$sql" "$DUCKDB_TEMP_DIR/merge_$domain" "$MERGE_THREADS" "$MERGE_MEM_LIMIT" "$domain"
  run_duckdb_phase "merge_$domain" "$DB_FILE" "$sql" "$WORKDIR/merge_$domain" "$domain_db"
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
  run_duckdb_phase finalize "$DB_FILE" "$sql" "$WORKDIR/99_finalize"
}

log_validation_metrics() {
  log "Final deduplication validation metrics:"
  "$DUCKDB_BIN" -readonly "$DB_FILE" -box -c "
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

cleanup_success() {
  if [[ -z "$RUN_ROOT" || "$RUN_ROOT" == "/" || "$RUN_ROOT" == "$TEMP_BASE" || "$RUN_ROOT" != "$TEMP_BASE"/run_* ]]; then
    echo "Refusing to remove suspicious RUN_ROOT: $RUN_ROOT" >&2
    exit 2
  fi
  log "Removing successful-run scratch directory: $RUN_ROOT"
  rm -rf "$RUN_ROOT"
}

validate_inputs
mkdir -p "$LOG_DIR" "$PHASE_SQL_DIR" "$DUCKDB_TEMP_DIR" "$WORKDIR" "$DOMAIN_DB_DIR" "$DUPLICATE_COUNT_DB_DIR" "$(dirname "$DB_FILE")" "$(dirname "$STAGE_DB")" "$TEMP_BASE"

{
  echo "== TriNetX deduplication =="
  echo "START                    : $(date --iso-8601=seconds)"
  echo "MODE                     : $MODE"
  echo "DUCKDB                   : $DUCKDB_BIN"
  echo "SQL_FILE                 : $SQL_FILE"
  echo "TNX_DIR                  : $TNX_DIR"
  echo "DUPCHECK_DB              : $DUPCHECK_DB"
  echo "DB_FILE                  : $DB_FILE"
  echo "DOMAIN_DB_DIR            : $DOMAIN_DB_DIR"
  echo "DUPLICATE_COUNT_DB_DIR   : $DUPLICATE_COUNT_DB_DIR"
  echo "DUPLICATE_COUNT_SCHEDULE : $DUPLICATE_COUNT_SCHEDULE"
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
} | tee "$LOG_FILE"

cat > "$MANIFEST" <<EOF_MANIFEST
MODE=$MODE
TNX_DIR=$TNX_DIR
DB_FILE=$DB_FILE
DOMAIN_DB_DIR=$DOMAIN_DB_DIR
DUPLICATE_COUNT_DB_DIR=$DUPLICATE_COUNT_DB_DIR
DUPLICATE_COUNT_SCHEDULE=$DUPLICATE_COUNT_SCHEDULE
COUNT_CONSOLIDATION_THREADS=$COUNT_CONSOLIDATION_THREADS
COUNT_CONSOLIDATION_MEM_LIMIT=$COUNT_CONSOLIDATION_MEM_LIMIT
PREP_THREADS=$PREP_THREADS
PREP_MEM_LIMIT=$PREP_MEM_LIMIT
MAP_THREADS=$MAP_THREADS
MAP_MEM_LIMIT=$MAP_MEM_LIMIT
DOMAIN_SMALL_THREADS=$DOMAIN_SMALL_THREADS
DOMAIN_SMALL_MEM_LIMIT=$DOMAIN_SMALL_MEM_LIMIT
DOMAIN_LARGE_THREADS=$DOMAIN_LARGE_THREADS
DOMAIN_LARGE_MEM_LIMIT=$DOMAIN_LARGE_MEM_LIMIT
DOMAIN_PARALLEL_JOBS=$DOMAIN_PARALLEL_JOBS
RUN_ROOT=$RUN_ROOT
STAGE_DB=$STAGE_DB
PHASE_SQL_DIR=$PHASE_SQL_DIR
DUCKDB_TEMP_DIR=$DUCKDB_TEMP_DIR
MERGE_THREADS=$MERGE_THREADS
MERGE_MEM_LIMIT=$MERGE_MEM_LIMIT
FINALIZE_THREADS=$FINALIZE_THREADS
FINALIZE_MEM_LIMIT=$FINALIZE_MEM_LIMIT
LOG_FILE=$LOG_FILE
EOF_MANIFEST

run_duplicate_counts
run_consolidate_duplicate_counts
run_prep
run_map
run_domains
run_merge
run_finalize

log "TriNetX deduplication completed successfully"
log_validation_metrics
cleanup_success
