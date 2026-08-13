#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat >&2 <<'USAGE'
Usage: run_build_cdm.sh

Production defaults:
  BATCH_COUNT=64
  THREADS=6
  MEM_LIMIT=480GB
  PARALLEL_BATCH_JOBS=8
  POLL_SEC=1

Important environment overrides:
  DUCKDB_BIN, TNX_DIR, SRC_DB, VOCAB_DIR, SQL_FILE
  TEMP_DIR, OUT_DIR, DB_FILE, SUMMARY_CSV, LOG_DIR
  WORKDIR, WORK_DB_FILE, BATCH_BASE_DB_FILE, DUCKDB_TEMP_DIR
  PARALLEL_BATCH_JOBS, BATCH_WORK_ROOT, BATCH_META_OUTPUT_DIR
  START_STAGE, FINALIZE_OUTPUT_DIR
  FINALIZE_THREADS, FINALIZE_WORKER_MEM_LIMIT, FINALIZE_PARALLEL_JOBS
  FINALIZE_CONDITION_PARALLEL_JOBS, FINALIZE_PROCEDURE_PARALLEL_JOBS
  FINALIZE_MEASUREMENT_PARALLEL_JOBS, FINALIZE_DRUG_PARALLEL_JOBS
  FINALIZE_OBSERVATION_PARALLEL_JOBS
  CONDITION_PERSON_CHUNK_SIZE, PROCEDURE_PERSON_CHUNK_SIZE
  START_BATCH, END_BATCH
  KEEP_PARTITIONS, KEEP_WORKDIR, KEEP_BATCH_WORK
  LOG_DUCKDB_OUTPUT, LOG_HEARTBEATS
USAGE
  exit 2
}

if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
  usage
fi

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" >/dev/null 2>&1 && pwd)"
STAMP="$(date +%F_%H%M%S)"
TNX_DIR="${TNX_DIR:-/mnt/dev/sda1/Trinetx_2025_formatted}"
SRC_DB="${SRC_DB:-$TNX_DIR/deduplication.duckdb}"
VOCAB_DIR="${VOCAB_DIR:-/mnt/dev/sda1/OMOP/omop_vocab/vocab}"
OUT_DIR="${OUT_DIR:-/mnt/dev/sda1/OMOP}"
DB_FILE="${DB_FILE:-$OUT_DIR/cdm_build.duckdb}"
SUMMARY_CSV="${SUMMARY_CSV:-$OUT_DIR/cdm_build_summary_stats.csv}"
SQL_FILE="${SQL_FILE:-$SCRIPT_DIR/build_cdm.sql}"
LOG_DIR="${LOG_DIR:-$SCRIPT_DIR/logs}"
DUCKDB_BIN="${DUCKDB_BIN:-/home/davidbstone_admin/.duckdb/cli/1.4.4/duckdb}"
THREADS="${THREADS:-6}"
MEM_LIMIT="${MEM_LIMIT:-480GB}"
TEMP_DIR="${TEMP_DIR:-/mnt/dev/nvme1n1p1/tmp_duckdb_cdm_build}"
NUMACTL="${NUMACTL:-1}"
HEARTBEAT_SEC="${HEARTBEAT_SEC:-600}"
LOG_HEARTBEATS="${LOG_HEARTBEATS:-1}"
LOG_DUCKDB_OUTPUT="${LOG_DUCKDB_OUTPUT:-0}"
POLL_SEC="${POLL_SEC:-1}"
LOCK_RETRY_COUNT="${LOCK_RETRY_COUNT:-10}"
LOCK_RETRY_SLEEP_SEC="${LOCK_RETRY_SLEEP_SEC:-30}"
BATCH_COUNT="${BATCH_COUNT:-64}"
START_BATCH="${START_BATCH:-0}"
END_BATCH="${END_BATCH:-$((BATCH_COUNT - 1))}"
PARALLEL_BATCH_JOBS="${PARALLEL_BATCH_JOBS:-8}"
FINALIZE_START="${FINALIZE_START:-condition}"
START_STAGE="${START_STAGE:-prep}"
KEEP_PARTITIONS="${KEEP_PARTITIONS:-0}"
KEEP_WORKDIR="${KEEP_WORKDIR:-0}"
KEEP_BATCH_WORK="${KEEP_BATCH_WORK:-0}"
FINALIZE_THREADS="${FINALIZE_THREADS:-6}"
FINALIZE_WORKER_MEM_LIMIT="${FINALIZE_WORKER_MEM_LIMIT:-60GB}"
FINALIZE_PARALLEL_JOBS="${FINALIZE_PARALLEL_JOBS:-8}"
FINALIZE_CONDITION_PARALLEL_JOBS="${FINALIZE_CONDITION_PARALLEL_JOBS:-$FINALIZE_PARALLEL_JOBS}"
FINALIZE_PROCEDURE_PARALLEL_JOBS="${FINALIZE_PROCEDURE_PARALLEL_JOBS:-$FINALIZE_PARALLEL_JOBS}"
FINALIZE_MEASUREMENT_PARALLEL_JOBS="${FINALIZE_MEASUREMENT_PARALLEL_JOBS:-6}"
FINALIZE_DRUG_PARALLEL_JOBS="${FINALIZE_DRUG_PARALLEL_JOBS:-6}"
FINALIZE_OBSERVATION_PARALLEL_JOBS="${FINALIZE_OBSERVATION_PARALLEL_JOBS:-$FINALIZE_PARALLEL_JOBS}"
CONDITION_PERSON_CHUNK_SIZE="${CONDITION_PERSON_CHUNK_SIZE:-500000}"
PROCEDURE_PERSON_CHUNK_SIZE="${PROCEDURE_PERSON_CHUNK_SIZE:-500000}"
MEASUREMENT_PERSON_CHUNK_SIZE="${MEASUREMENT_PERSON_CHUNK_SIZE:-500000}"
DRUG_PERSON_CHUNK_SIZE="${DRUG_PERSON_CHUNK_SIZE:-500000}"
OBSERVATION_PERSON_CHUNK_SIZE="${OBSERVATION_PERSON_CHUNK_SIZE:-500000}"
MAIN_BASHPID=$BASHPID

mkdir -p "$OUT_DIR" "$LOG_DIR" "$TEMP_DIR"
WORKDIR="${WORKDIR:-$(mktemp -d "$TEMP_DIR/.tmp_build_cdm_XXXXXXXX")}"
mkdir -p "$WORKDIR"
RENDER_DIR="$WORKDIR/rendered_sql"
PHASE_OUTPUT_DIR="$WORKDIR/phase_outputs"
WORK_DB_FILE="${WORK_DB_FILE:-$WORKDIR/cdm_build_work.duckdb}"
WORK_SUMMARY_CSV="$WORKDIR/cdm_build_summary_stats.csv"
RUN_TAG="$(basename "$WORKDIR")"
DUCKDB_TEMP_DIR="${DUCKDB_TEMP_DIR:-$TEMP_DIR/${RUN_TAG}_duckdb_temp}"
PARTITION_DB_FILE="${PARTITION_DB_FILE:-$TEMP_DIR/${RUN_TAG}_partitions.duckdb}"
BATCH_OUTPUT_DIR="${BATCH_OUTPUT_DIR:-$TEMP_DIR/${RUN_TAG}_batch_outputs}"
BATCH_META_OUTPUT_DIR="${BATCH_META_OUTPUT_DIR:-$TEMP_DIR/${RUN_TAG}_batch_meta}"
BATCH_WORK_ROOT="${BATCH_WORK_ROOT:-$TEMP_DIR/${RUN_TAG}_batch_work}"
FINALIZE_OUTPUT_DIR="${FINALIZE_OUTPUT_DIR:-$TEMP_DIR/${RUN_TAG}_finalize_outputs}"
BATCH_BASE_DB_FILE="${BATCH_BASE_DB_FILE:-$WORKDIR/cdm_build_batch_base.duckdb}"
LOG_FILE="$LOG_DIR/build_cdm_${STAMP}.log"

mkdir -p "$RENDER_DIR" "$PHASE_OUTPUT_DIR" "$BATCH_WORK_ROOT" "$DUCKDB_TEMP_DIR"
mkdir -p \
  "$BATCH_OUTPUT_DIR/condition" \
  "$BATCH_OUTPUT_DIR/procedure" \
  "$BATCH_OUTPUT_DIR/measurement/lab_result" \
  "$BATCH_OUTPUT_DIR/measurement/vitals_signs" \
  "$BATCH_OUTPUT_DIR/measurement/procedure" \
  "$BATCH_OUTPUT_DIR/measurement/diagnosis" \
  "$BATCH_OUTPUT_DIR/measurement/tumor_properties" \
  "$BATCH_OUTPUT_DIR/measurement/tumor" \
  "$BATCH_OUTPUT_DIR/measurement/genomic" \
  "$BATCH_OUTPUT_DIR/drug/medication_drug" \
  "$BATCH_OUTPUT_DIR/drug/medication_ingredient" \
  "$BATCH_OUTPUT_DIR/drug/procedure" \
  "$BATCH_OUTPUT_DIR/drug/oncology_treatment" \
  "$BATCH_OUTPUT_DIR/device" \
  "$BATCH_OUTPUT_DIR/observation/diagnosis" \
  "$BATCH_OUTPUT_DIR/observation/procedure" \
  "$BATCH_OUTPUT_DIR/observation/oncology_treatment" \
  "$BATCH_OUTPUT_DIR/observation/genomic" \
  "$BATCH_OUTPUT_DIR/episode_candidates" \
  "$FINALIZE_OUTPUT_DIR/condition" \
  "$FINALIZE_OUTPUT_DIR/condition_bridge" \
  "$FINALIZE_OUTPUT_DIR/procedure" \
  "$FINALIZE_OUTPUT_DIR/procedure_bridge" \
  "$FINALIZE_OUTPUT_DIR/measurement" \
  "$FINALIZE_OUTPUT_DIR/measurement_bridge" \
  "$FINALIZE_OUTPUT_DIR/drug" \
  "$FINALIZE_OUTPUT_DIR/drug_bridge" \
  "$FINALIZE_OUTPUT_DIR/observation" \
  "$FINALIZE_OUTPUT_DIR/observation_bridge" \
  "$BATCH_META_OUTPUT_DIR/batch_source_row_counts" \
  "$BATCH_META_OUTPUT_DIR/batch_emitted_row_counts" \
  "$BATCH_META_OUTPUT_DIR/batch_standard_mapped_row_counts"

log() {
  local ts
  ts=$(date --iso-8601=seconds)
  printf '[%s] %s\n' "$ts" "$*" | tee -a "$LOG_FILE"
}

status_row() {
  :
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

duckdb_child_pid() {
  local parent_pid=$1
  pgrep -P "$parent_pid" -f '/duckdb' | head -n 1 || true
}

cleanup() {
  local status=$?
  trap - EXIT INT TERM HUP
  if [[ "$BASHPID" -ne "$MAIN_BASHPID" ]]; then
    exit "$status"
  fi
  if [[ "$status" -eq 0 && "$KEEP_PARTITIONS" != "1" ]]; then
    rm -f "$PARTITION_DB_FILE" "$PARTITION_DB_FILE.wal"
    rm -rf "$BATCH_OUTPUT_DIR" "$BATCH_META_OUTPUT_DIR"
    rm -rf "$FINALIZE_OUTPUT_DIR"
  else
    printf 'Keeping scratch for inspection: partition_db=%s batch_output_dir=%s batch_meta_output_dir=%s finalize_output_dir=%s\n' "$PARTITION_DB_FILE" "$BATCH_OUTPUT_DIR" "$BATCH_META_OUTPUT_DIR" "$FINALIZE_OUTPUT_DIR" >&2
  fi
  if [[ "$status" -eq 0 && "$KEEP_BATCH_WORK" != "1" ]]; then
    rm -rf "$BATCH_WORK_ROOT"
  else
    printf 'Keeping batch work for inspection: %s\n' "$BATCH_WORK_ROOT" >&2
  fi
  if [[ "$status" -eq 0 && "$KEEP_WORKDIR" != "1" ]]; then
    rm -rf "$DUCKDB_TEMP_DIR"
  else
    printf 'Keeping DuckDB temp directory for inspection: %s\n' "$DUCKDB_TEMP_DIR" >&2
  fi
  if [[ "$status" -eq 0 && "$KEEP_WORKDIR" != "1" ]]; then
    rm -rf "$WORKDIR"
  else
    printf 'Keeping workdir for inspection: %s\n' "$WORKDIR" >&2
  fi
  exit "$status"
}
trap cleanup EXIT INT TERM HUP

[[ -f "$DUCKDB_BIN" ]] || { echo "DuckDB binary not found: $DUCKDB_BIN" >&2; exit 2; }
[[ -x "$DUCKDB_BIN" ]] || { echo "DuckDB binary is not executable: $DUCKDB_BIN" >&2; exit 2; }
[[ -d "$TNX_DIR" ]] || { echo "Missing TNX_DIR: $TNX_DIR" >&2; exit 2; }
[[ -f "$SRC_DB" ]] || { echo "Missing SRC_DB: $SRC_DB" >&2; exit 2; }
[[ -d "$VOCAB_DIR" ]] || { echo "Missing VOCAB_DIR: $VOCAB_DIR" >&2; exit 2; }
[[ -f "$SQL_FILE" ]] || { echo "Missing SQL_FILE: $SQL_FILE" >&2; exit 2; }
[[ "$BATCH_COUNT" -ge 1 ]] || { echo "BATCH_COUNT must be >= 1" >&2; exit 2; }
[[ "$START_BATCH" -ge 0 ]] || { echo "START_BATCH must be >= 0" >&2; exit 2; }
[[ "$END_BATCH" -ge "$START_BATCH" ]] || { echo "END_BATCH must be >= START_BATCH" >&2; exit 2; }
[[ "$END_BATCH" -lt "$BATCH_COUNT" ]] || { echo "END_BATCH must be < BATCH_COUNT" >&2; exit 2; }
[[ "$PARALLEL_BATCH_JOBS" -ge 1 ]] || { echo "PARALLEL_BATCH_JOBS must be >= 1" >&2; exit 2; }
[[ "$LOG_HEARTBEATS" == "0" || "$LOG_HEARTBEATS" == "1" ]] || { echo "LOG_HEARTBEATS must be 0 or 1" >&2; exit 2; }
[[ "$LOG_DUCKDB_OUTPUT" == "0" || "$LOG_DUCKDB_OUTPUT" == "1" ]] || { echo "LOG_DUCKDB_OUTPUT must be 0 or 1" >&2; exit 2; }
[[ "$FINALIZE_THREADS" -ge 1 ]] || { echo "FINALIZE_THREADS must be >= 1" >&2; exit 2; }
[[ "$FINALIZE_PARALLEL_JOBS" -ge 1 ]] || { echo "FINALIZE_PARALLEL_JOBS must be >= 1" >&2; exit 2; }
[[ "$FINALIZE_CONDITION_PARALLEL_JOBS" -ge 1 ]] || { echo "FINALIZE_CONDITION_PARALLEL_JOBS must be >= 1" >&2; exit 2; }
[[ "$FINALIZE_PROCEDURE_PARALLEL_JOBS" -ge 1 ]] || { echo "FINALIZE_PROCEDURE_PARALLEL_JOBS must be >= 1" >&2; exit 2; }
[[ "$FINALIZE_MEASUREMENT_PARALLEL_JOBS" -ge 1 ]] || { echo "FINALIZE_MEASUREMENT_PARALLEL_JOBS must be >= 1" >&2; exit 2; }
[[ "$FINALIZE_DRUG_PARALLEL_JOBS" -ge 1 ]] || { echo "FINALIZE_DRUG_PARALLEL_JOBS must be >= 1" >&2; exit 2; }
[[ "$FINALIZE_OBSERVATION_PARALLEL_JOBS" -ge 1 ]] || { echo "FINALIZE_OBSERVATION_PARALLEL_JOBS must be >= 1" >&2; exit 2; }
[[ "$CONDITION_PERSON_CHUNK_SIZE" -ge 1 ]] || { echo "CONDITION_PERSON_CHUNK_SIZE must be >= 1" >&2; exit 2; }
[[ "$PROCEDURE_PERSON_CHUNK_SIZE" -ge 1 ]] || { echo "PROCEDURE_PERSON_CHUNK_SIZE must be >= 1" >&2; exit 2; }
[[ "$MEASUREMENT_PERSON_CHUNK_SIZE" -ge 1 ]] || { echo "MEASUREMENT_PERSON_CHUNK_SIZE must be >= 1" >&2; exit 2; }
[[ "$DRUG_PERSON_CHUNK_SIZE" -ge 1 ]] || { echo "DRUG_PERSON_CHUNK_SIZE must be >= 1" >&2; exit 2; }
[[ "$OBSERVATION_PERSON_CHUNK_SIZE" -ge 1 ]] || { echo "OBSERVATION_PERSON_CHUNK_SIZE must be >= 1" >&2; exit 2; }

"$DUCKDB_BIN" -readonly "$SRC_DB" -c "
SELECT CASE
  WHEN EXISTS (
    SELECT 1
    FROM information_schema.tables
    WHERE table_schema = 'dedup'
      AND table_name = 'medication_ingredient_dedup'
  )
  THEN 'SRC_DB medication_ingredient_dedup validation passed'
  ELSE error('SRC_DB is missing dedup.medication_ingredient_dedup')
END AS status_message;
" >/dev/null

case "$FINALIZE_START" in
  condition|condition_procedure|condition_plan|procedure|procedure_plan|measurement_plan|drug_plan|device|observation_plan|death|episode|episode_event|summary|tail) ;;
  *) echo "Unsupported FINALIZE_START: $FINALIZE_START" >&2; exit 2 ;;
esac

case "$START_STAGE" in
  prep|partition|batch|merge_batch_meta|finalize|export_summary) ;;
  *) echo "Unsupported START_STAGE: $START_STAGE" >&2; exit 2 ;;
esac

render_phase_sql() {
  local phase=$1
  local output_sql=$2
  local batch_id=${3:-0}
  local batch_remainder=${4:-0}
  local resume_source_table=${5:-}
  local resume_chunk_id=${6:-0}
  local phase_threads=${7:-$THREADS}
  local phase_mem_limit=${8:-$MEM_LIMIT}
  local phase_temp_dir=${9:-$DUCKDB_TEMP_DIR}

  mkdir -p "$phase_temp_dir"
  python3 - "$SQL_FILE" "$output_sql" "$phase" "$phase_threads" "$phase_mem_limit" "$phase_temp_dir" "$PARTITION_DB_FILE" "$BATCH_OUTPUT_DIR" "$BATCH_META_OUTPUT_DIR" "$FINALIZE_OUTPUT_DIR" "$TNX_DIR" "$SRC_DB" "$VOCAB_DIR" "$BATCH_COUNT" "$batch_remainder" "$batch_id" "$CONDITION_PERSON_CHUNK_SIZE" "$PROCEDURE_PERSON_CHUNK_SIZE" "$MEASUREMENT_PERSON_CHUNK_SIZE" "$DRUG_PERSON_CHUNK_SIZE" "$OBSERVATION_PERSON_CHUNK_SIZE" "$resume_source_table" "$resume_chunk_id" <<'PY'
import re
import sys
from pathlib import Path

def sql_quote(value: str) -> str:
    return value.replace("'", "''")

(
    template_path,
    output_path,
    phase,
    threads,
    mem_limit,
    temp_dir,
    partition_db,
    batch_output_dir,
    batch_meta_output_dir,
    finalize_output_dir,
    tnx_dir,
    src_db,
    vocab_dir,
    batch_count,
    batch_remainder,
    batch_id,
    condition_chunk_size,
    procedure_chunk_size,
    measurement_chunk_size,
    drug_chunk_size,
    observation_chunk_size,
    resume_source_table,
    resume_chunk_id,
) = sys.argv[1:]

s = Path(template_path).read_text()
common_marker = '-- >>> COMMON END'
prep_marker = '-- >>> PREP START'
partition_marker = '-- >>> PARTITION START'
batch_marker = '-- >>> BATCH START'
merge_marker = '-- >>> MERGE BATCH META START'
finalize_marker = '-- >>> FINALIZE START'

try:
    common_ix = s.index(common_marker)
    prep_ix = s.index(prep_marker)
    partition_ix = s.index(partition_marker)
    batch_ix = s.index(batch_marker)
    merge_ix = s.index(merge_marker)
    finalize_ix = s.index(finalize_marker)
except ValueError as exc:
    raise SystemExit(f"Missing batching marker in SQL template: {exc}")

common = s[:common_ix]
prep_prelude = s[common_ix:prep_ix]
prep = s[prep_ix:partition_ix]
partition = s[partition_ix:batch_ix]
batch = s[batch_ix:merge_ix]
merge_batch_meta = s[merge_ix:finalize_ix]
finalize = s[finalize_ix:]

finalize_markers = {
    "condition_plan": "-- >>> FINALIZE CONDITION PLAN START",
    "condition_chunk": "-- >>> FINALIZE CONDITION CHUNK START",
    "condition_assemble": "-- >>> FINALIZE CONDITION ASSEMBLE START",
    "procedure_plan": "-- >>> FINALIZE PROCEDURE PLAN START",
    "procedure_chunk": "-- >>> FINALIZE PROCEDURE CHUNK START",
    "procedure_assemble": "-- >>> FINALIZE PROCEDURE ASSEMBLE START",
    "measurement_plan": "-- >>> FINALIZE MEASUREMENT PLAN START",
    "measurement_chunk": "-- >>> FINALIZE MEASUREMENT CHUNK START",
    "measurement_cleanup": "-- >>> FINALIZE MEASUREMENT CLEANUP START",
    "drug_plan": "-- >>> FINALIZE DRUG PLAN START",
    "drug_chunk": "-- >>> FINALIZE DRUG CHUNK START",
    "drug_cleanup": "-- >>> FINALIZE DRUG CLEANUP START",
    "device": "-- >>> FINALIZE DEVICE START",
    "observation_plan": "-- >>> FINALIZE OBSERVATION PLAN START",
    "observation_chunk": "-- >>> FINALIZE OBSERVATION CHUNK START",
    "observation_cleanup": "-- >>> FINALIZE OBSERVATION CLEANUP START",
    "death": "-- >>> FINALIZE DEATH START",
    "episode": "-- >>> FINALIZE EPISODE START",
    "episode_event": "-- >>> FINALIZE EPISODE EVENT START",
    "summary": "-- >>> FINALIZE SUMMARY START",
}

phase_map = {
    "prep": common + prep_prelude + prep,
    "partition": common + partition,
    "batch": common + batch,
    "merge_batch_meta": common + merge_batch_meta,
}

if phase == "condition":
    phase = "condition_plan"
elif phase == "condition_procedure":
    phase = "condition_plan"
elif phase == "procedure":
    phase = "procedure_plan"

if phase in finalize_markers or phase == "tail":
    ordered = list(finalize_markers.items())
    starts = []
    for name, marker in ordered:
        try:
            starts.append((name, finalize.index(marker)))
        except ValueError as exc:
            raise SystemExit(f"Missing finalize marker {marker}: {exc}")
    starts.sort(key=lambda item: item[1])
    finalize_prelude = finalize[:starts[0][1]]
    spans = {}
    for idx, (name, start_ix) in enumerate(starts):
        end_ix = len(finalize) if idx == len(starts) - 1 else starts[idx + 1][1]
        spans[name] = finalize[start_ix:end_ix]
    readonly_chunk_phases = {
        "condition_chunk",
        "procedure_chunk",
        "measurement_chunk",
        "drug_chunk",
        "observation_chunk",
    }
    common_runtime_end_marker = "-- Step 1: attach the deduplicated source database"
    common_runtime_end_ix = common.index(common_runtime_end_marker)
    readonly_common = common[:common_runtime_end_ix]
    if phase == "tail":
        phase_map[phase] = common + finalize_prelude + spans["death"] + spans["episode"] + spans["episode_event"] + spans["summary"]
    elif phase in readonly_chunk_phases:
        phase_map[phase] = readonly_common + spans[phase]
    else:
        phase_map[phase] = common + finalize_prelude + spans[phase]

if phase not in phase_map:
    raise SystemExit(f"Unsupported phase: {phase}")
s = phase_map[phase]

def replace_one(pattern: str, replacement: str, label: str) -> None:
    global s
    s, count = re.subn(pattern, replacement, s, flags=re.MULTILINE)
    if count != 1:
        raise SystemExit(f"Expected exactly 1 {label} setting in SQL template, found {count}")

replace_one(r"^PRAGMA\s+threads\s*=.*;$", f"PRAGMA threads = {threads};", "PRAGMA threads")
replace_one(r"^PRAGMA\s+memory_limit\s*=.*;$", f"PRAGMA memory_limit = '{sql_quote(mem_limit)}';", "PRAGMA memory_limit")
replace_one(r"^PRAGMA\s+temp_directory\s*=.*;$", f"PRAGMA temp_directory = '{sql_quote(temp_dir)}';", "PRAGMA temp_directory")
replace_one(r"^SET\s+VARIABLE\s+partition_db\s*=.*;$", f"SET VARIABLE partition_db = '{sql_quote(partition_db)}';", "partition_db")
replace_one(r"^SET\s+VARIABLE\s+batch_output_dir\s*=.*;$", f"SET VARIABLE batch_output_dir = '{sql_quote(batch_output_dir)}';", "batch_output_dir")
replace_one(r"^SET\s+VARIABLE\s+finalize_output_dir\s*=.*;$", f"SET VARIABLE finalize_output_dir = '{sql_quote(finalize_output_dir)}';", "finalize_output_dir")
replace_one(r"^SET\s+VARIABLE\s+batch_meta_output_dir\s*=.*;$", f"SET VARIABLE batch_meta_output_dir = '{sql_quote(batch_meta_output_dir)}';", "batch_meta_output_dir")
replace_one(r"^SET\s+VARIABLE\s+tnx_dir\s*=.*;$", f"SET VARIABLE tnx_dir = '{sql_quote(tnx_dir)}';", "tnx_dir")
replace_one(r"^SET\s+VARIABLE\s+src_db\s*=.*;$", f"SET VARIABLE src_db = '{sql_quote(src_db)}';", "src_db")
replace_one(r"^SET\s+VARIABLE\s+vocab_dir\s*=.*;$", f"SET VARIABLE vocab_dir = '{sql_quote(vocab_dir)}';", "vocab_dir")
replace_one(r"^SET\s+VARIABLE\s+batch_modulus\s*=.*;$", f"SET VARIABLE batch_modulus = {batch_count};", "batch_modulus")
replace_one(r"^SET\s+VARIABLE\s+batch_remainder\s*=.*;$", f"SET VARIABLE batch_remainder = {batch_remainder};", "batch_remainder")
replace_one(r"^SET\s+VARIABLE\s+batch_id\s*=.*;$", f"SET VARIABLE batch_id = {batch_id};", "batch_id")
replace_one(r"^SET\s+VARIABLE\s+condition_person_chunk_size\s*=.*;$", f"SET VARIABLE condition_person_chunk_size = {condition_chunk_size};", "condition_person_chunk_size")
replace_one(r"^SET\s+VARIABLE\s+procedure_person_chunk_size\s*=.*;$", f"SET VARIABLE procedure_person_chunk_size = {procedure_chunk_size};", "procedure_person_chunk_size")
replace_one(r"^SET\s+VARIABLE\s+measurement_person_chunk_size\s*=.*;$", f"SET VARIABLE measurement_person_chunk_size = {measurement_chunk_size};", "measurement_person_chunk_size")
replace_one(r"^SET\s+VARIABLE\s+drug_person_chunk_size\s*=.*;$", f"SET VARIABLE drug_person_chunk_size = {drug_chunk_size};", "drug_person_chunk_size")
replace_one(r"^SET\s+VARIABLE\s+observation_person_chunk_size\s*=.*;$", f"SET VARIABLE observation_person_chunk_size = {observation_chunk_size};", "observation_person_chunk_size")
replace_one(r"^SET\s+VARIABLE\s+resume_source_table\s*=.*;$", f"SET VARIABLE resume_source_table = '{sql_quote(resume_source_table)}';", "resume_source_table")
replace_one(r"^SET\s+VARIABLE\s+resume_chunk_id\s*=.*;$", f"SET VARIABLE resume_chunk_id = {resume_chunk_id};", "resume_chunk_id")

partition_attach = f"ATTACH '{sql_quote(partition_db)}' AS partitiondb;"
if phase not in {"prep", "partition"}:
    partition_attach = f"ATTACH '{sql_quote(partition_db)}' AS partitiondb (READ_ONLY);"
if re.search(r"^ATTACH\s+'__PARTITION_DB__'\s+AS\s+partitiondb.*;$", s, flags=re.MULTILINE):
    replace_one(r"^ATTACH\s+'__PARTITION_DB__'\s+AS\s+partitiondb.*;$", partition_attach, "partitiondb attach")
s = s.replace("__SRC_DB__", sql_quote(src_db))
s = s.replace("__PARTITION_DB__", sql_quote(partition_db))

Path(output_path).write_text(s)
PY
}

run_phase() {
  local phase_name=$1
  local sql_path=$2
  local db_file=$3
  local detail=${4:-}
  local stream_output=${5:-0}
  local readonly_mode=${6:-0}
  local attempt=1
  local safe_detail safe_phase run_output time_output artifact_label
  safe_phase="${phase_name//[^[:alnum:]_.-]/_}"
  safe_detail="${detail:-no_detail}"
  safe_detail="${safe_detail//[^[:alnum:]_.-]/_}"
  if [[ ${#safe_detail} -gt 120 ]]; then
    safe_detail="${safe_detail:0:120}"
  fi
  artifact_label="${safe_phase}_${safe_detail}"
  run_output="$PHASE_OUTPUT_DIR/${artifact_label}.duckdb.out"
  time_output="$PHASE_OUTPUT_DIR/${artifact_label}.time.out"

  while true; do
    : > "$run_output"
    : > "$time_output"
    log "START phase=$phase_name attempt=$attempt${detail:+ detail=\"$detail\"} db=$db_file output=$run_output"
    status_row "$phase_name" "started" 0 "" "$(dir_bytes "$TEMP_DIR")" "$(file_bytes "$db_file")" "$detail;attempt=$attempt"

    local start_epoch
    start_epoch=$(date +%s)

    set +e
    if [[ "$NUMACTL" == "1" ]] && command -v numactl >/dev/null 2>&1; then
      if [[ "$readonly_mode" == "1" ]]; then
        /usr/bin/time -o "$time_output" -f 'elapsed_sec=%e cpu_pct=%P max_rss_kb=%M' \
          numactl --interleave=all \
          "$DUCKDB_BIN" -readonly "$db_file" -f "$sql_path" </dev/null >"$run_output" 2>&1 &
      else
        /usr/bin/time -o "$time_output" -f 'elapsed_sec=%e cpu_pct=%P max_rss_kb=%M' \
          numactl --interleave=all \
          "$DUCKDB_BIN" "$db_file" -f "$sql_path" </dev/null >"$run_output" 2>&1 &
      fi
    else
      if [[ "$readonly_mode" == "1" ]]; then
        /usr/bin/time -o "$time_output" -f 'elapsed_sec=%e cpu_pct=%P max_rss_kb=%M' \
          "$DUCKDB_BIN" -readonly "$db_file" -f "$sql_path" </dev/null >"$run_output" 2>&1 &
      else
        /usr/bin/time -o "$time_output" -f 'elapsed_sec=%e cpu_pct=%P max_rss_kb=%M' \
          "$DUCKDB_BIN" "$db_file" -f "$sql_path" </dev/null >"$run_output" 2>&1 &
      fi
    fi
    local runner_pid=$!

    local next_heartbeat_epoch
    next_heartbeat_epoch=$start_epoch
    while kill -0 "$runner_pid" >/dev/null 2>&1; do
      local now_epoch elapsed
      now_epoch=$(date +%s)
      elapsed=$((now_epoch - start_epoch))
      if [[ "$LOG_HEARTBEATS" == "1" && "$now_epoch" -ge "$next_heartbeat_epoch" ]]; then
        local child_pid rss_gb io_detail temp_bytes db_bytes
        child_pid=$(duckdb_child_pid "$runner_pid")
        rss_gb=""
        io_detail=""
        if [[ -n "$child_pid" ]]; then
          local rss_kb
          rss_kb=$(ps -o rss= -p "$child_pid" | tr -d ' ' || true)
          if [[ -n "$rss_kb" ]]; then
            rss_gb=$(awk -v kb="$rss_kb" 'BEGIN {printf "%.2f", kb / 1024 / 1024}')
          fi
          if [[ -r "/proc/$child_pid/io" ]]; then
            local read_bytes write_bytes
            read_bytes=$(awk '/read_bytes:/ {print $2}' "/proc/$child_pid/io" 2>/dev/null || true)
            write_bytes=$(awk '/write_bytes:/ {print $2}' "/proc/$child_pid/io" 2>/dev/null || true)
            io_detail="duckdb_pid=$child_pid;read_bytes=$read_bytes;write_bytes=$write_bytes"
          else
            io_detail="duckdb_pid=$child_pid"
          fi
        else
          io_detail="duckdb_pid=unknown"
        fi
        temp_bytes=$(dir_bytes "$TEMP_DIR")
        db_bytes=$(file_bytes "$db_file")
        log "Heartbeat: phase=$phase_name elapsed=${elapsed}s rss_gb=${rss_gb:-na} temp_bytes=$temp_bytes db_bytes=$db_bytes $io_detail"
        status_row "$phase_name" "running" "$elapsed" "${rss_gb:-}" "$temp_bytes" "$db_bytes" "$detail;$io_detail"
        next_heartbeat_epoch=$((now_epoch + HEARTBEAT_SEC))
      fi
      sleep "$POLL_SEC"
    done

    wait "$runner_pid"
    local cmd_status=$?
    set -e

    local end_epoch elapsed temp_bytes db_bytes
    end_epoch=$(date +%s)
    elapsed=$((end_epoch - start_epoch))
    temp_bytes=$(dir_bytes "$TEMP_DIR")
    db_bytes=$(file_bytes "$db_file")

    local timing_line elapsed_sec cpu_pct max_rss_kb max_rss_gb
    timing_line=""
    elapsed_sec=""
    cpu_pct=""
    max_rss_kb=""
    max_rss_gb=""
    if [[ -f "$time_output" ]]; then
      timing_line=$(<"$time_output")
      elapsed_sec=$(awk -F'[ =]' '{for (i=1; i<=NF; i++) if ($i=="elapsed_sec") print $(i+1)}' "$time_output")
      cpu_pct=$(awk -F'[ =%]' '{for (i=1; i<=NF; i++) if ($i=="cpu_pct") print $(i+1)}' "$time_output")
      max_rss_kb=$(awk -F'[ =]' '{for (i=1; i<=NF; i++) if ($i=="max_rss_kb") print $(i+1)}' "$time_output")
      if [[ -n "$max_rss_kb" ]]; then
        max_rss_gb=$(awk -v kb="$max_rss_kb" 'BEGIN {printf "%.2f", kb / 1024 / 1024}')
      fi
    fi

    log "DONE phase=$phase_name attempt=$attempt exit_code=$cmd_status elapsed_sec=${elapsed_sec:-na} cpu_pct=${cpu_pct:-na} max_rss_gb=${max_rss_gb:-na} output=$run_output"
    if [[ "$LOG_DUCKDB_OUTPUT" == "1" || "$cmd_status" -ne 0 ]]; then
      cat "$run_output" | tee -a "$LOG_FILE"
    fi

    if [[ "$cmd_status" -eq 0 ]]; then
      status_row "$phase_name" "finished" "$elapsed" "" "$temp_bytes" "$db_bytes" "$detail;attempt=$attempt"
      break
    fi

    status_row "$phase_name" "error" "$elapsed" "" "$temp_bytes" "$db_bytes" "$detail;attempt=$attempt"
    if grep -q 'Conflicting lock is held' "$run_output" && [[ "$attempt" -lt "$LOCK_RETRY_COUNT" ]]; then
      log "Database lock detected during $phase_name; retrying in $LOCK_RETRY_SLEEP_SEC seconds"
      sleep "$LOCK_RETRY_SLEEP_SEC"
      attempt=$((attempt + 1))
      continue
    fi

    log "$phase_name failed. DB left at $db_file for inspection."
    return "$cmd_status"
  done
}

run_phase_with_temp_cleanup() {
  local cleanup_dir=$1
  shift
  if run_phase "$@"; then
    if [[ -n "$cleanup_dir" && "$cleanup_dir" == "$DUCKDB_TEMP_DIR"/* ]]; then
      rm -rf "$cleanup_dir"
    fi
    return 0
  else
    return $?
  fi
}

query_db() {
  local sql=$1
  "$DUCKDB_BIN" "$WORK_DB_FILE" -c "$sql" 2>/dev/null
}

run_batch_job() {
  local batch_index=$1
  local batch_label
  batch_label=$(printf '%06d' "$batch_index")
  local batch_db="$BATCH_WORK_ROOT/batch_${batch_label}.duckdb"
  local batch_sql="$RENDER_DIR/build_cdm_batch_${batch_label}.sql"
  local batch_temp_dir="$DUCKDB_TEMP_DIR/batch_${batch_label}"
  cp --reflink=auto "$BATCH_BASE_DB_FILE" "$batch_db"
  render_phase_sql batch "$batch_sql" "$batch_index" "$batch_index" "" 0 "$THREADS" "$MEM_LIMIT" "$batch_temp_dir"
  run_phase_with_temp_cleanup "$batch_temp_dir" \
    "batch" "$batch_sql" "$batch_db" "batch_id=$batch_index;batch_remainder=$batch_index;batch_modulus=$BATCH_COUNT" 0
  if [[ "$KEEP_BATCH_WORK" != "1" ]]; then
    rm -f "$batch_db" "$batch_db.wal"
  fi
  log "Completed batch $batch_index of $END_BATCH"
}

run_parallel_batches() {
  local batch_index=$START_BATCH
  local active=0
  local failure=0
  while [[ "$batch_index" -le "$END_BATCH" ]]; do
    run_batch_job "$batch_index" &
    active=$((active + 1))
    batch_index=$((batch_index + 1))
    if [[ "$active" -ge "$PARALLEL_BATCH_JOBS" ]]; then
      if ! wait -n; then
        failure=1
      fi
      active=$((active - 1))
    fi
  done
  while [[ "$active" -gt 0 ]]; do
    if ! wait -n; then
      failure=1
    fi
    active=$((active - 1))
  done
  if [[ "$failure" -ne 0 ]]; then
    log "One or more parallel batch workers failed."
    exit 1
  fi
}

merge_batch_meta() {
  local merge_sql="$RENDER_DIR/build_cdm_merge_batch_meta.sql"
  render_phase_sql merge_batch_meta "$merge_sql"
  run_phase "merge_batch_meta" "$merge_sql" "$WORK_DB_FILE" "scope=batch_meta_merge" 1
}

clear_finalize_outputs() {
  local domain=$1
  local bridge_domain=${2:-}
  find "$FINALIZE_OUTPUT_DIR/$domain" -maxdepth 1 -type f -name '*.parquet' -delete 2>/dev/null || true
  if [[ -n "$bridge_domain" ]]; then
    find "$FINALIZE_OUTPUT_DIR/$bridge_domain" -maxdepth 1 -type f -name '*.parquet' -delete 2>/dev/null || true
  fi
}

run_condition_finalize() {
  local plan_sql="$RENDER_DIR/build_cdm_condition_plan.sql"
  render_phase_sql condition_plan "$plan_sql" 0 0 "" 0 "$FINALIZE_THREADS" "$FINALIZE_WORKER_MEM_LIMIT"
  run_phase "condition_plan" "$plan_sql" "$WORK_DB_FILE" "scope=condition_plan;chunk_size=$CONDITION_PERSON_CHUNK_SIZE" 1

  clear_finalize_outputs condition condition_bridge

  local active=0
  local failure=0
  while IFS=$'\t' read -r chunk_id min_person_id max_person_id row_count condition_id_start condition_id_end; do
    [[ -n "${chunk_id:-}" ]] || continue
    local chunk_sql="$RENDER_DIR/build_cdm_condition_${chunk_id}.sql"
    local chunk_temp_dir="$DUCKDB_TEMP_DIR/finalize_condition_${chunk_id}"
    render_phase_sql condition_chunk "$chunk_sql" 0 0 "" "$chunk_id" "$FINALIZE_THREADS" "$FINALIZE_WORKER_MEM_LIMIT" "$chunk_temp_dir"
    run_phase_with_temp_cleanup "$chunk_temp_dir" \
      "condition_chunk" "$chunk_sql" "$WORK_DB_FILE" \
      "chunk_id=$chunk_id;person_range=$min_person_id-$max_person_id;row_count=$row_count;condition_id_start=$condition_id_start;condition_id_end=$condition_id_end" 1 1 &
    active=$((active + 1))
    if [[ "$active" -ge "$FINALIZE_CONDITION_PARALLEL_JOBS" ]]; then
      if ! wait -n; then
        failure=1
        break
      fi
      active=$((active - 1))
    fi
  done < <(query_db "COPY (SELECT chunk_id, min_person_id, max_person_id, row_count, condition_id_start, condition_id_end FROM meta.resume_condition_chunk_plan ORDER BY chunk_id) TO '/dev/stdout' (FORMAT CSV, DELIMITER '\t', HEADER false);")
  while [[ "$active" -gt 0 ]]; do
    if ! wait -n; then
      failure=1
    fi
    active=$((active - 1))
  done
  if [[ "$failure" -ne 0 ]]; then
    log "One or more condition finalize chunk workers failed."
    exit 1
  fi

  local assemble_sql="$RENDER_DIR/build_cdm_condition_assemble.sql"
  render_phase_sql condition_assemble "$assemble_sql" 0 0 "" 0 "$THREADS" "$MEM_LIMIT"
  run_phase "condition_assemble" "$assemble_sql" "$WORK_DB_FILE" "scope=condition_assemble" 1
}

run_procedure_finalize() {
  local plan_sql="$RENDER_DIR/build_cdm_procedure_plan.sql"
  render_phase_sql procedure_plan "$plan_sql" 0 0 "" 0 "$FINALIZE_THREADS" "$FINALIZE_WORKER_MEM_LIMIT"
  run_phase "procedure_plan" "$plan_sql" "$WORK_DB_FILE" "scope=procedure_plan;chunk_size=$PROCEDURE_PERSON_CHUNK_SIZE" 1

  clear_finalize_outputs procedure procedure_bridge

  local active=0
  local failure=0
  while IFS=$'\t' read -r chunk_id min_person_id max_person_id row_count procedure_id_start procedure_id_end; do
    [[ -n "${chunk_id:-}" ]] || continue
    local chunk_sql="$RENDER_DIR/build_cdm_procedure_${chunk_id}.sql"
    local chunk_temp_dir="$DUCKDB_TEMP_DIR/finalize_procedure_${chunk_id}"
    render_phase_sql procedure_chunk "$chunk_sql" 0 0 "" "$chunk_id" "$FINALIZE_THREADS" "$FINALIZE_WORKER_MEM_LIMIT" "$chunk_temp_dir"
    run_phase_with_temp_cleanup "$chunk_temp_dir" \
      "procedure_chunk" "$chunk_sql" "$WORK_DB_FILE" \
      "chunk_id=$chunk_id;person_range=$min_person_id-$max_person_id;row_count=$row_count;procedure_id_start=$procedure_id_start;procedure_id_end=$procedure_id_end" 1 1 &
    active=$((active + 1))
    if [[ "$active" -ge "$FINALIZE_PROCEDURE_PARALLEL_JOBS" ]]; then
      if ! wait -n; then
        failure=1
        break
      fi
      active=$((active - 1))
    fi
  done < <(query_db "COPY (SELECT chunk_id, min_person_id, max_person_id, row_count, procedure_id_start, procedure_id_end FROM meta.resume_procedure_chunk_plan ORDER BY chunk_id) TO '/dev/stdout' (FORMAT CSV, DELIMITER '\t', HEADER false);")
  while [[ "$active" -gt 0 ]]; do
    if ! wait -n; then
      failure=1
    fi
    active=$((active - 1))
  done
  if [[ "$failure" -ne 0 ]]; then
    log "One or more procedure finalize chunk workers failed."
    exit 1
  fi

  local assemble_sql="$RENDER_DIR/build_cdm_procedure_assemble.sql"
  render_phase_sql procedure_assemble "$assemble_sql" 0 0 "" 0 "$THREADS" "$MEM_LIMIT"
  run_phase "procedure_assemble" "$assemble_sql" "$WORK_DB_FILE" "scope=procedure_assemble" 1
}

run_measurement_finalize() {
  local plan_sql="$RENDER_DIR/build_cdm_measurement_plan.sql"
  render_phase_sql measurement_plan "$plan_sql" 0 0 "" 0 "$FINALIZE_THREADS" "$FINALIZE_WORKER_MEM_LIMIT"
  run_phase "measurement_plan" "$plan_sql" "$WORK_DB_FILE" "scope=measurement_plan;chunk_size=$MEASUREMENT_PERSON_CHUNK_SIZE" 1

  clear_finalize_outputs measurement measurement_bridge

  local active=0
  local failure=0
  while IFS=$'\t' read -r source_table chunk_id source_priority min_person_id max_person_id row_count measurement_id_start measurement_id_end; do
    [[ -n "${source_table:-}" ]] || continue
    local chunk_sql="$RENDER_DIR/build_cdm_measurement_${source_table}_${chunk_id}.sql"
    local chunk_temp_dir="$DUCKDB_TEMP_DIR/finalize_measurement_${source_table}_${chunk_id}"
    render_phase_sql measurement_chunk "$chunk_sql" 0 0 "$source_table" "$chunk_id" "$FINALIZE_THREADS" "$FINALIZE_WORKER_MEM_LIMIT" "$chunk_temp_dir"
    run_phase_with_temp_cleanup "$chunk_temp_dir" \
      "measurement_chunk" "$chunk_sql" "$WORK_DB_FILE" \
      "source_table=$source_table;chunk_id=$chunk_id;person_range=$min_person_id-$max_person_id;row_count=$row_count;measurement_id_start=$measurement_id_start;measurement_id_end=$measurement_id_end" 1 1 &
    active=$((active + 1))
    if [[ "$active" -ge "$FINALIZE_MEASUREMENT_PARALLEL_JOBS" ]]; then
      if ! wait -n; then
        failure=1
        break
      fi
      active=$((active - 1))
    fi
  done < <(query_db "COPY (SELECT source_table, chunk_id, source_priority, min_person_id, max_person_id, row_count, measurement_id_start, measurement_id_end FROM meta.resume_measurement_chunk_plan ORDER BY source_priority, chunk_id) TO '/dev/stdout' (FORMAT CSV, DELIMITER '\t', HEADER false);")
  while [[ "$active" -gt 0 ]]; do
    if ! wait -n; then
      failure=1
    fi
    active=$((active - 1))
  done
  if [[ "$failure" -ne 0 ]]; then
    log "One or more measurement finalize chunk workers failed."
    exit 1
  fi

  local cleanup_sql="$RENDER_DIR/build_cdm_measurement_cleanup.sql"
  render_phase_sql measurement_cleanup "$cleanup_sql" 0 0 "" 0 "$THREADS" "$MEM_LIMIT"
  run_phase "measurement_cleanup" "$cleanup_sql" "$WORK_DB_FILE" "scope=measurement_cleanup" 1
}

run_drug_finalize() {
  local plan_sql="$RENDER_DIR/build_cdm_drug_plan.sql"
  render_phase_sql drug_plan "$plan_sql" 0 0 "" 0 "$FINALIZE_THREADS" "$FINALIZE_WORKER_MEM_LIMIT"
  run_phase "drug_plan" "$plan_sql" "$WORK_DB_FILE" "scope=drug_plan;chunk_size=$DRUG_PERSON_CHUNK_SIZE" 1

  clear_finalize_outputs drug drug_bridge

  local active=0
  local failure=0
  while IFS=$'\t' read -r source_table chunk_id source_priority min_person_id max_person_id row_count drug_id_start drug_id_end; do
    [[ -n "${source_table:-}" ]] || continue
    local chunk_sql="$RENDER_DIR/build_cdm_drug_${source_table}_${chunk_id}.sql"
    local chunk_temp_dir="$DUCKDB_TEMP_DIR/finalize_drug_${source_table}_${chunk_id}"
    render_phase_sql drug_chunk "$chunk_sql" 0 0 "$source_table" "$chunk_id" "$FINALIZE_THREADS" "$FINALIZE_WORKER_MEM_LIMIT" "$chunk_temp_dir"
    run_phase_with_temp_cleanup "$chunk_temp_dir" \
      "drug_chunk" "$chunk_sql" "$WORK_DB_FILE" \
      "source_table=$source_table;chunk_id=$chunk_id;person_range=$min_person_id-$max_person_id;row_count=$row_count;drug_id_start=$drug_id_start;drug_id_end=$drug_id_end" 1 1 &
    active=$((active + 1))
    if [[ "$active" -ge "$FINALIZE_DRUG_PARALLEL_JOBS" ]]; then
      if ! wait -n; then
        failure=1
        break
      fi
      active=$((active - 1))
    fi
  done < <(query_db "COPY (SELECT source_table, chunk_id, source_priority, min_person_id, max_person_id, row_count, drug_id_start, drug_id_end FROM meta.resume_drug_chunk_plan ORDER BY source_priority, chunk_id) TO '/dev/stdout' (FORMAT CSV, DELIMITER '\t', HEADER false);")
  while [[ "$active" -gt 0 ]]; do
    if ! wait -n; then
      failure=1
    fi
    active=$((active - 1))
  done
  if [[ "$failure" -ne 0 ]]; then
    log "One or more drug finalize chunk workers failed."
    exit 1
  fi

  local cleanup_sql="$RENDER_DIR/build_cdm_drug_cleanup.sql"
  render_phase_sql drug_cleanup "$cleanup_sql" 0 0 "" 0 "$THREADS" "$MEM_LIMIT"
  run_phase "drug_cleanup" "$cleanup_sql" "$WORK_DB_FILE" "scope=drug_cleanup" 1
}

run_observation_finalize() {
  local plan_sql="$RENDER_DIR/build_cdm_observation_plan.sql"
  render_phase_sql observation_plan "$plan_sql" 0 0 "" 0 "$FINALIZE_THREADS" "$FINALIZE_WORKER_MEM_LIMIT"
  run_phase "observation_plan" "$plan_sql" "$WORK_DB_FILE" "scope=observation_plan;chunk_size=$OBSERVATION_PERSON_CHUNK_SIZE" 1

  clear_finalize_outputs observation observation_bridge

  local active=0
  local failure=0
  while IFS=$'\t' read -r source_table chunk_id source_priority min_person_id max_person_id row_count observation_id_start observation_id_end; do
    [[ -n "${source_table:-}" ]] || continue
    local chunk_sql="$RENDER_DIR/build_cdm_observation_${source_table}_${chunk_id}.sql"
    local chunk_temp_dir="$DUCKDB_TEMP_DIR/finalize_observation_${source_table}_${chunk_id}"
    render_phase_sql observation_chunk "$chunk_sql" 0 0 "$source_table" "$chunk_id" "$FINALIZE_THREADS" "$FINALIZE_WORKER_MEM_LIMIT" "$chunk_temp_dir"
    run_phase_with_temp_cleanup "$chunk_temp_dir" \
      "observation_chunk" "$chunk_sql" "$WORK_DB_FILE" \
      "source_table=$source_table;chunk_id=$chunk_id;person_range=$min_person_id-$max_person_id;row_count=$row_count;observation_id_start=$observation_id_start;observation_id_end=$observation_id_end" 1 1 &
    active=$((active + 1))
    if [[ "$active" -ge "$FINALIZE_OBSERVATION_PARALLEL_JOBS" ]]; then
      if ! wait -n; then
        failure=1
        break
      fi
      active=$((active - 1))
    fi
  done < <(query_db "COPY (SELECT source_table, chunk_id, source_priority, min_person_id, max_person_id, row_count, observation_id_start, observation_id_end FROM meta.resume_observation_chunk_plan ORDER BY source_priority, chunk_id) TO '/dev/stdout' (FORMAT CSV, DELIMITER '\t', HEADER false);")
  while [[ "$active" -gt 0 ]]; do
    if ! wait -n; then
      failure=1
    fi
    active=$((active - 1))
  done
  if [[ "$failure" -ne 0 ]]; then
    log "One or more observation finalize chunk workers failed."
    exit 1
  fi

  local cleanup_sql="$RENDER_DIR/build_cdm_observation_cleanup.sql"
  render_phase_sql observation_cleanup "$cleanup_sql" 0 0 "" 0 "$THREADS" "$MEM_LIMIT"
  run_phase "observation_cleanup" "$cleanup_sql" "$WORK_DB_FILE" "scope=observation_cleanup" 1
}

run_finalize_sequence() {
  local phase="$FINALIZE_START"

  if [[ "$phase" == "condition" || "$phase" == "condition_procedure" || "$phase" == "condition_plan" ]]; then
    run_condition_finalize
    phase="procedure_plan"
  fi
  if [[ "$phase" == "procedure" || "$phase" == "procedure_plan" ]]; then
    run_procedure_finalize
    phase="measurement_plan"
  fi
  if [[ "$phase" == "measurement_plan" ]]; then
    run_measurement_finalize
    phase="drug_plan"
  fi
  if [[ "$phase" == "drug_plan" ]]; then
    run_drug_finalize
    phase="device"
  fi
  if [[ "$phase" == "device" ]]; then
    local sql="$RENDER_DIR/build_cdm_finalize_device.sql"
    render_phase_sql device "$sql"
    run_phase "finalize_device" "$sql" "$WORK_DB_FILE" "scope=device_finalize" 1
    phase="observation_plan"
  fi
  if [[ "$phase" == "observation_plan" ]]; then
    run_observation_finalize
    phase="tail"
  fi
  if [[ "$phase" == "tail" ]]; then
    local sql="$RENDER_DIR/build_cdm_finalize_tail.sql"
    render_phase_sql tail "$sql"
    run_phase "finalize_tail" "$sql" "$WORK_DB_FILE" "scope=death_episode_episode_event_summary" 1
    phase="done"
  fi
  if [[ "$phase" == "death" ]]; then
    local sql="$RENDER_DIR/build_cdm_finalize_death.sql"
    render_phase_sql death "$sql"
    run_phase "finalize_death" "$sql" "$WORK_DB_FILE" "scope=death_finalize" 1
    phase="episode"
  fi
  if [[ "$phase" == "episode" ]]; then
    local sql="$RENDER_DIR/build_cdm_finalize_episode.sql"
    render_phase_sql episode "$sql"
    run_phase "finalize_episode" "$sql" "$WORK_DB_FILE" "scope=episode_finalize" 1
    phase="episode_event"
  fi
  if [[ "$phase" == "episode_event" ]]; then
    local sql="$RENDER_DIR/build_cdm_finalize_episode_event.sql"
    render_phase_sql episode_event "$sql"
    run_phase "finalize_episode_event" "$sql" "$WORK_DB_FILE" "scope=episode_event_finalize" 1
    phase="summary"
  fi
  if [[ "$phase" == "summary" ]]; then
    local sql="$RENDER_DIR/build_cdm_finalize_summary.sql"
    render_phase_sql summary "$sql"
    run_phase "finalize_summary" "$sql" "$WORK_DB_FILE" "scope=summary_rebuild" 1
  fi
}

{
  echo "== build_cdm (global maps + file-backed batches + chunked finalize) =="
  echo "START                         : $(date --iso-8601=seconds)"
  echo "DUCKDB                        : $DUCKDB_BIN"
  echo "SQL_FILE                      : $SQL_FILE"
  echo "TNX_DIR                       : $TNX_DIR"
  echo "SRC_DB                        : $SRC_DB"
  echo "VOCAB_DIR                     : $VOCAB_DIR"
  echo "OUT_DIR                       : $OUT_DIR"
  echo "WORKDIR                       : $WORKDIR"
  echo "WORK_DB_FILE                  : $WORK_DB_FILE"
  echo "BATCH_BASE_DB_FILE            : $BATCH_BASE_DB_FILE"
  echo "DUCKDB_TEMP_DIR               : $DUCKDB_TEMP_DIR"
  echo "PARTITION_DB_FILE             : $PARTITION_DB_FILE"
  echo "BATCH_OUTPUT_DIR              : $BATCH_OUTPUT_DIR"
  echo "BATCH_META_OUTPUT_DIR         : $BATCH_META_OUTPUT_DIR"
  echo "BATCH_WORK_ROOT               : $BATCH_WORK_ROOT"
  echo "FINALIZE_OUTPUT_DIR           : $FINALIZE_OUTPUT_DIR"
  echo "FINAL_DB_FILE                 : $DB_FILE"
  echo "FINAL_SUMMARY_CSV             : $SUMMARY_CSV"
  echo "THREADS                       : $THREADS"
  echo "MEM_LIMIT                     : $MEM_LIMIT"
  echo "FINALIZE_THREADS              : $FINALIZE_THREADS"
  echo "FINALIZE_WORKER_MEM_LIMIT     : $FINALIZE_WORKER_MEM_LIMIT"
  echo "FINALIZE_PARALLEL_JOBS        : $FINALIZE_PARALLEL_JOBS"
  echo "FINALIZE_CONDITION_PARALLEL_JOBS    : $FINALIZE_CONDITION_PARALLEL_JOBS"
  echo "FINALIZE_PROCEDURE_PARALLEL_JOBS    : $FINALIZE_PROCEDURE_PARALLEL_JOBS"
  echo "FINALIZE_MEASUREMENT_PARALLEL_JOBS  : $FINALIZE_MEASUREMENT_PARALLEL_JOBS"
  echo "FINALIZE_DRUG_PARALLEL_JOBS         : $FINALIZE_DRUG_PARALLEL_JOBS"
  echo "FINALIZE_OBSERVATION_PARALLEL_JOBS  : $FINALIZE_OBSERVATION_PARALLEL_JOBS"
  echo "CONDITION_PERSON_CHUNK_SIZE   : $CONDITION_PERSON_CHUNK_SIZE"
  echo "PROCEDURE_PERSON_CHUNK_SIZE   : $PROCEDURE_PERSON_CHUNK_SIZE"
  echo "MEASUREMENT_PERSON_CHUNK_SIZE : $MEASUREMENT_PERSON_CHUNK_SIZE"
  echo "DRUG_PERSON_CHUNK_SIZE        : $DRUG_PERSON_CHUNK_SIZE"
  echo "OBSERVATION_PERSON_CHUNK_SIZE : $OBSERVATION_PERSON_CHUNK_SIZE"
  echo "TEMP_DIR                      : $TEMP_DIR"
  echo "NUMACTL                       : $NUMACTL"
  echo "POLL_SEC                      : $POLL_SEC"
  echo "HEARTBEAT_SEC                 : $HEARTBEAT_SEC"
  echo "LOG_HEARTBEATS                : $LOG_HEARTBEATS"
  echo "LOG_DUCKDB_OUTPUT             : $LOG_DUCKDB_OUTPUT"
  echo "BATCH_COUNT                   : $BATCH_COUNT"
  echo "START_BATCH                   : $START_BATCH"
  echo "END_BATCH                     : $END_BATCH"
  echo "PARALLEL_BATCH_JOBS           : $PARALLEL_BATCH_JOBS"
  echo "FINALIZE_START                : $FINALIZE_START"
  echo "START_STAGE                   : $START_STAGE"
  echo "KEEP_PARTITIONS               : $KEEP_PARTITIONS"
  echo "KEEP_WORKDIR                  : $KEEP_WORKDIR"
  echo "KEEP_BATCH_WORK               : $KEEP_BATCH_WORK"
  echo "LOG_FILE                      : $LOG_FILE"
  echo "Disk free                     :"
  df -h "$OUT_DIR" "$TEMP_DIR"
} | tee "$LOG_FILE"

status_row "pipeline" "started" 0 "" "$(dir_bytes "$TEMP_DIR")" "$(file_bytes "$WORK_DB_FILE")" \
  "work_db=$WORK_DB_FILE;partition_db=$PARTITION_DB_FILE;batch_output_dir=$BATCH_OUTPUT_DIR;batch_meta_output_dir=$BATCH_META_OUTPUT_DIR;finalize_output_dir=$FINALIZE_OUTPUT_DIR;batches=$BATCH_COUNT;parallel_jobs=$PARALLEL_BATCH_JOBS;start_stage=$START_STAGE"

if [[ "$START_STAGE" == "prep" ]]; then
  prep_sql="$RENDER_DIR/build_cdm_prep.sql"
  render_phase_sql prep "$prep_sql" 0 0
  run_phase "prep" "$prep_sql" "$WORK_DB_FILE" "scope=global_prep" 1
  START_STAGE="partition"
fi

if [[ "$START_STAGE" == "partition" ]]; then
  partition_sql="$RENDER_DIR/build_cdm_partition.sql"
  render_phase_sql partition "$partition_sql" 0 0
  run_phase "partition" "$partition_sql" "$WORK_DB_FILE" "scope=global_partition" 1
  START_STAGE="batch"
fi

if [[ "$START_STAGE" == "batch" ]]; then
  log "Checkpointing and snapshotting prepared work DB for isolated batch workers"
  "$DUCKDB_BIN" "$WORK_DB_FILE" -c "CHECKPOINT;" </dev/null >> "$LOG_FILE" 2>&1
  cp --reflink=auto "$WORK_DB_FILE" "$BATCH_BASE_DB_FILE"

  run_parallel_batches

  expected_batches=$((END_BATCH - START_BATCH + 1))
  for subdir in batch_source_row_counts batch_emitted_row_counts batch_standard_mapped_row_counts; do
    count=$(find "$BATCH_META_OUTPUT_DIR/$subdir" -maxdepth 1 -name 'batch_*.parquet' | wc -l)
    if [[ "$count" -ne "$expected_batches" ]]; then
      log "Expected $expected_batches files in $BATCH_META_OUTPUT_DIR/$subdir, found $count"
      exit 1
    fi
  done
  START_STAGE="merge_batch_meta"
fi

if [[ "$START_STAGE" == "merge_batch_meta" ]]; then
  merge_batch_meta
  START_STAGE="finalize"
fi

if [[ "$START_STAGE" == "finalize" ]]; then
  run_finalize_sequence
  START_STAGE="export_summary"
fi

if [[ "$START_STAGE" == "export_summary" ]]; then
  log "Exporting summary CSV"
  status_row "export_summary" "started" "" "" "$(dir_bytes "$TEMP_DIR")" "$(file_bytes "$WORK_DB_FILE")" ""
  "$DUCKDB_BIN" "$WORK_DB_FILE" -c "COPY (SELECT * FROM meta.summary_stats ORDER BY CASE WHEN source_table = 'TOTAL' THEN 1 ELSE 0 END, source_table) TO '${WORK_SUMMARY_CSV}' (FORMAT CSV, HEADER);" \
    </dev/null 2>&1 | tee -a "$LOG_FILE"
  status_row "export_summary" "finished" "" "" "$(dir_bytes "$TEMP_DIR")" "$(file_bytes "$WORK_DB_FILE")" "summary_csv=$WORK_SUMMARY_CSV"
fi

[[ -s "$WORK_SUMMARY_CSV" ]] || { log "Expected summary CSV was not produced: $WORK_SUMMARY_CSV"; exit 1; }
[[ -s "$WORK_DB_FILE" ]] || { log "Expected work DB was not produced: $WORK_DB_FILE"; exit 1; }

log "Replacing final outputs"
status_row "replace_outputs" "started" "" "" "$(dir_bytes "$TEMP_DIR")" "$(file_bytes "$WORK_DB_FILE")" ""
mv -f "$WORK_DB_FILE" "$DB_FILE"
mv -f "$WORK_SUMMARY_CSV" "$SUMMARY_CSV"
status_row "replace_outputs" "finished" "" "" "$(dir_bytes "$TEMP_DIR")" "$(file_bytes "$DB_FILE")" \
  "db_file=$DB_FILE;summary_csv=$SUMMARY_CSV"

log "Final summary stats:"
"$DUCKDB_BIN" "$DB_FILE" -c "SELECT * FROM meta.summary_stats ORDER BY CASE WHEN source_table = 'TOTAL' THEN 1 ELSE 0 END, source_table;" </dev/null | tee -a "$LOG_FILE"

log "Final CDM row counts:"
"$DUCKDB_BIN" "$DB_FILE" -c "
SELECT 'person' AS table_name, COUNT(*)::BIGINT AS row_count FROM cdm.person
UNION ALL SELECT 'visit_occurrence', COUNT(*) FROM cdm.visit_occurrence
UNION ALL SELECT 'condition_occurrence', COUNT(*) FROM cdm.condition_occurrence
UNION ALL SELECT 'procedure_occurrence', COUNT(*) FROM cdm.procedure_occurrence
UNION ALL SELECT 'measurement', COUNT(*) FROM cdm.measurement
UNION ALL SELECT 'drug_exposure', COUNT(*) FROM cdm.drug_exposure
UNION ALL SELECT 'device_exposure', COUNT(*) FROM cdm.device_exposure
UNION ALL SELECT 'observation', COUNT(*) FROM cdm.observation
UNION ALL SELECT 'death', COUNT(*) FROM cdm.death
UNION ALL SELECT 'episode', COUNT(*) FROM cdm.episode
UNION ALL SELECT 'episode_event', COUNT(*) FROM cdm.episode_event
ORDER BY table_name;
" </dev/null | tee -a "$LOG_FILE"

status_row "pipeline" "finished" "" "" "$(dir_bytes "$TEMP_DIR")" "$(file_bytes "$DB_FILE")" "success"
log "build_cdm completed successfully"
