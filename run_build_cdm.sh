#!/usr/bin/env bash
set -euo pipefail

###############################################################################
# Initialization
###############################################################################

# Builds OMOP CDM tables from deduplicated TriNetX data and vocabularies.
[[ $# -eq 0 ]] || { echo "This wrapper accepts no command-line arguments; run it through Nextflow." >&2; exit 2; }

STAMP="$(date +%F_%H%M%S)"
START_EPOCH="$(date +%s)"
TNX_DIR="${TNX_DIR:?Set TNX_DIR through Nextflow}"
SRC_DB="$TNX_DIR/deduplication.duckdb"
VOCAB_DIR="${VOCAB_DIR:?Set VOCAB_DIR through Nextflow}"
OUT_DIR="${OUT_DIR:?Set OUT_DIR through Nextflow}"
DB_FILE="$OUT_DIR/cdm_build.duckdb"
SQL_FILE="${SQL_FILE:?Set SQL_FILE through Nextflow}"
LOG_DIR="${LOG_DIR:?Set LOG_DIR through Nextflow}"
DUCKDB_BIN="${DUCKDB_BIN:?Set DUCKDB_BIN through Nextflow}"
THREADS="${THREADS:-6}"
MEM_LIMIT="${MEM_LIMIT:-480GB}"
TEMP_BASE="${TEMP_BASE:?Set TEMP_BASE through Nextflow}"
TEMP_DIR="$TEMP_BASE"
NUMACTL="${NUMACTL:-1}"
LOG_DUCKDB_OUTPUT="${LOG_DUCKDB_OUTPUT:-0}"
BATCH_COUNT="${BATCH_COUNT:-64}"
PARALLEL_BATCH_JOBS="${PARALLEL_BATCH_JOBS:-8}"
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

###############################################################################
# Working directories and cleanup
###############################################################################

mkdir -p "$OUT_DIR" "$LOG_DIR" "$TEMP_DIR"
WORKDIR="$(mktemp -d "$TEMP_DIR/.tmp_build_cdm_XXXXXXXX")"
mkdir -p "$WORKDIR"
RENDER_DIR="$WORKDIR/rendered_sql"
PHASE_OUTPUT_DIR="$WORKDIR/phase_outputs"
WORK_DB_FILE="$WORKDIR/cdm_build_work.duckdb"
RUN_TAG="$(basename "$WORKDIR")"
DUCKDB_TEMP_DIR="$TEMP_DIR/${RUN_TAG}_duckdb_temp"
PARTITION_DB_FILE="$TEMP_DIR/${RUN_TAG}_partitions.duckdb"
BATCH_OUTPUT_DIR="$TEMP_DIR/${RUN_TAG}_batch_outputs"
BATCH_META_OUTPUT_DIR="$TEMP_DIR/${RUN_TAG}_batch_meta"
BATCH_WORK_ROOT="$TEMP_DIR/${RUN_TAG}_batch_work"
FINALIZE_OUTPUT_DIR="$TEMP_DIR/${RUN_TAG}_finalize_outputs"
BATCH_BASE_DB_FILE="$WORKDIR/cdm_build_batch_base.duckdb"
LOG_FILE="$LOG_DIR/build_cdm_${STAMP}.log"

log() {
  local ts
  ts=$(date --iso-8601=seconds)
  printf '[%s] %s\n' "$ts" "$*" | tee -a "$LOG_FILE"
}

file_bytes() {
  local path=$1
  if [[ -f "$path" ]]; then
    stat -c '%s' "$path"
  else
    echo 0
  fi
}

cleanup() {
  local status=$?
  trap - EXIT INT TERM HUP
  if [[ "$BASHPID" -ne "$MAIN_BASHPID" ]]; then
    exit "$status"
  fi
  if [[ "$status" -ne 0 ]]; then
    log "build_cdm failed (exit_code=$status)"
  fi
  rm -f \
    "$WORK_DB_FILE" "$WORK_DB_FILE.wal" \
    "$BATCH_BASE_DB_FILE" "$BATCH_BASE_DB_FILE.wal" \
    "$PARTITION_DB_FILE" "$PARTITION_DB_FILE.wal"
  rm -rf "$BATCH_OUTPUT_DIR" "$BATCH_META_OUTPUT_DIR" "$FINALIZE_OUTPUT_DIR"
  rm -rf "$BATCH_WORK_ROOT" "$DUCKDB_TEMP_DIR" "$WORKDIR"
  exit "$status"
}

[[ "$WORK_DB_FILE" != "$DB_FILE" ]] || { echo "WORK_DB_FILE must differ from DB_FILE" >&2; exit 2; }
[[ "$BATCH_BASE_DB_FILE" != "$DB_FILE" ]] || { echo "BATCH_BASE_DB_FILE must differ from DB_FILE" >&2; exit 2; }
[[ "$PARTITION_DB_FILE" != "$DB_FILE" ]] || { echo "PARTITION_DB_FILE must differ from DB_FILE" >&2; exit 2; }
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP

rm -f \
  "$WORK_DB_FILE" "$WORK_DB_FILE.wal" \
  "$BATCH_BASE_DB_FILE" "$BATCH_BASE_DB_FILE.wal" \
  "$PARTITION_DB_FILE" "$PARTITION_DB_FILE.wal"
rm -rf "$RENDER_DIR" "$PHASE_OUTPUT_DIR" "$DUCKDB_TEMP_DIR" \
  "$BATCH_OUTPUT_DIR" "$BATCH_META_OUTPUT_DIR" "$BATCH_WORK_ROOT" \
  "$FINALIZE_OUTPUT_DIR"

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

###############################################################################
# Input and requirement validation
###############################################################################

[[ -x "$DUCKDB_BIN" ]] || { echo "DuckDB binary is missing or not executable: $DUCKDB_BIN" >&2; exit 2; }
command -v python3 >/dev/null 2>&1 || { echo "Python 3 not found" >&2; exit 2; }
[[ -x /usr/bin/time ]] || { echo "Required executable not found: /usr/bin/time" >&2; exit 2; }
[[ -d "$TNX_DIR" ]] || { echo "Missing TNX_DIR: $TNX_DIR" >&2; exit 2; }
[[ -f "$SRC_DB" ]] || { echo "Missing SRC_DB: $SRC_DB" >&2; exit 2; }
[[ -d "$VOCAB_DIR" ]] || { echo "Missing VOCAB_DIR: $VOCAB_DIR" >&2; exit 2; }
[[ -f "$SQL_FILE" ]] || { echo "Missing SQL_FILE: $SQL_FILE" >&2; exit 2; }
for name in \
  THREADS BATCH_COUNT PARALLEL_BATCH_JOBS FINALIZE_THREADS \
  FINALIZE_PARALLEL_JOBS FINALIZE_CONDITION_PARALLEL_JOBS \
  FINALIZE_PROCEDURE_PARALLEL_JOBS FINALIZE_MEASUREMENT_PARALLEL_JOBS \
  FINALIZE_DRUG_PARALLEL_JOBS FINALIZE_OBSERVATION_PARALLEL_JOBS \
  CONDITION_PERSON_CHUNK_SIZE PROCEDURE_PERSON_CHUNK_SIZE \
  MEASUREMENT_PERSON_CHUNK_SIZE DRUG_PERSON_CHUNK_SIZE \
  OBSERVATION_PERSON_CHUNK_SIZE
do
  [[ "${!name}" =~ ^[1-9][0-9]*$ ]] || { echo "$name must be a positive integer: ${!name}" >&2; exit 2; }
done
[[ "$LOG_DUCKDB_OUTPUT" == "0" || "$LOG_DUCKDB_OUTPUT" == "1" ]] || { echo "LOG_DUCKDB_OUTPUT must be 0 or 1" >&2; exit 2; }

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

###############################################################################
# Execution staging
###############################################################################

render_phase_sql() {
  local phase=$1
  local output_sql=$2
  local batch_id=${3:-0}
  local batch_remainder=${4:-0}
  local selected_source_table=${5:-}
  local selected_chunk_id=${6:-0}
  local phase_threads=${7:-$THREADS}
  local phase_mem_limit=${8:-$MEM_LIMIT}
  local phase_temp_dir=${9:-$DUCKDB_TEMP_DIR}

  mkdir -p "$phase_temp_dir"
  python3 - "$SQL_FILE" "$output_sql" "$phase" "$phase_threads" "$phase_mem_limit" "$phase_temp_dir" "$PARTITION_DB_FILE" "$BATCH_OUTPUT_DIR" "$BATCH_META_OUTPUT_DIR" "$FINALIZE_OUTPUT_DIR" "$TNX_DIR" "$SRC_DB" "$VOCAB_DIR" "$BATCH_COUNT" "$batch_remainder" "$batch_id" "$CONDITION_PERSON_CHUNK_SIZE" "$PROCEDURE_PERSON_CHUNK_SIZE" "$MEASUREMENT_PERSON_CHUNK_SIZE" "$DRUG_PERSON_CHUNK_SIZE" "$OBSERVATION_PERSON_CHUNK_SIZE" "$selected_source_table" "$selected_chunk_id" <<'PY'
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
    selected_source_table,
    selected_chunk_id,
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
    s, count = re.subn(pattern, lambda _: replacement, s, flags=re.MULTILINE)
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
replace_one(r"^SET\s+VARIABLE\s+resume_source_table\s*=.*;$", f"SET VARIABLE resume_source_table = '{sql_quote(selected_source_table)}';", "resume_source_table")
replace_one(r"^SET\s+VARIABLE\s+resume_chunk_id\s*=.*;$", f"SET VARIABLE resume_chunk_id = {selected_chunk_id};", "resume_chunk_id")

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
  local readonly_mode=${5:-0}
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

  local -a duckdb_cmd=("$DUCKDB_BIN")
  [[ "$readonly_mode" == "1" ]] && duckdb_cmd+=(-readonly)
  duckdb_cmd+=("$db_file" -f "$sql_path")
  if [[ "$NUMACTL" == "1" ]] && command -v numactl >/dev/null 2>&1; then
    duckdb_cmd=(numactl --interleave=all "${duckdb_cmd[@]}")
  fi

  : > "$run_output"
  : > "$time_output"
  log "START phase=$phase_name${detail:+ detail=\"$detail\"} db=$db_file output=$run_output"

  set +e
  /usr/bin/time -o "$time_output" -f 'elapsed_sec=%e cpu_pct=%P max_rss_kb=%M' \
    "${duckdb_cmd[@]}" </dev/null >"$run_output" 2>&1
  local cmd_status=$?
  set -e

  local elapsed_sec="" cpu_pct="" max_rss_kb="" max_rss_gb=""
  if [[ -f "$time_output" ]]; then
    elapsed_sec=$(awk -F'[ =]' '{for (i=1; i<=NF; i++) if ($i=="elapsed_sec") print $(i+1)}' "$time_output")
    cpu_pct=$(awk -F'[ =%]' '{for (i=1; i<=NF; i++) if ($i=="cpu_pct") print $(i+1)}' "$time_output")
    max_rss_kb=$(awk -F'[ =]' '{for (i=1; i<=NF; i++) if ($i=="max_rss_kb") print $(i+1)}' "$time_output")
    if [[ -n "$max_rss_kb" ]]; then
      max_rss_gb=$(awk -v kb="$max_rss_kb" 'BEGIN {printf "%.2f", kb / 1024 / 1024}')
    fi
  fi

  if [[ "$LOG_DUCKDB_OUTPUT" == "1" || "$cmd_status" -ne 0 ]]; then
    tee -a "$LOG_FILE" <"$run_output"
  fi

  if [[ "$cmd_status" -ne 0 ]]; then
    log "FAILED phase=$phase_name exit_code=$cmd_status elapsed_sec=${elapsed_sec:-na} cpu_pct=${cpu_pct:-na} max_rss_gb=${max_rss_gb:-na} output=$run_output"
    return "$cmd_status"
  fi

  log "DONE phase=$phase_name elapsed_sec=${elapsed_sec:-na} cpu_pct=${cpu_pct:-na} max_rss_gb=${max_rss_gb:-na} output=$run_output"
}

run_phase_with_temp_cleanup() {
  local cleanup_dir=$1
  shift
  run_phase "$@" || return $?
  if [[ -n "$cleanup_dir" && "$cleanup_dir" == "$DUCKDB_TEMP_DIR"/* ]]; then
    rm -rf "$cleanup_dir"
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
    "batch" "$batch_sql" "$batch_db" "batch_id=$batch_index;batch_remainder=$batch_index;batch_modulus=$BATCH_COUNT"
  rm -f "$batch_db" "$batch_db.wal"
  log "Completed batch $batch_index of $((BATCH_COUNT - 1))"
}

run_parallel_batches() {
  local batch_index=0
  local active=0
  local failure=0
  while [[ "$batch_index" -lt "$BATCH_COUNT" ]]; do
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
  run_phase "merge_batch_meta" "$merge_sql" "$WORK_DB_FILE" "scope=batch_meta_merge"
}

run_condition_finalize() {
  local plan_sql="$RENDER_DIR/build_cdm_condition_plan.sql"
  render_phase_sql condition_plan "$plan_sql" 0 0 "" 0 "$FINALIZE_THREADS" "$FINALIZE_WORKER_MEM_LIMIT"
  run_phase "condition_plan" "$plan_sql" "$WORK_DB_FILE" "scope=condition_plan;chunk_size=$CONDITION_PERSON_CHUNK_SIZE"

  local active=0
  local failure=0
  while IFS=$'\t' read -r chunk_id min_person_id max_person_id row_count condition_id_start condition_id_end; do
    [[ -n "${chunk_id:-}" ]] || continue
    local chunk_sql="$RENDER_DIR/build_cdm_condition_${chunk_id}.sql"
    local chunk_temp_dir="$DUCKDB_TEMP_DIR/finalize_condition_${chunk_id}"
    render_phase_sql condition_chunk "$chunk_sql" 0 0 "" "$chunk_id" "$FINALIZE_THREADS" "$FINALIZE_WORKER_MEM_LIMIT" "$chunk_temp_dir"
    run_phase_with_temp_cleanup "$chunk_temp_dir" \
      "condition_chunk" "$chunk_sql" "$WORK_DB_FILE" \
      "chunk_id=$chunk_id;person_range=$min_person_id-$max_person_id;row_count=$row_count;condition_id_start=$condition_id_start;condition_id_end=$condition_id_end" 1 &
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
  run_phase "condition_assemble" "$assemble_sql" "$WORK_DB_FILE" "scope=condition_assemble"
}

run_procedure_finalize() {
  local plan_sql="$RENDER_DIR/build_cdm_procedure_plan.sql"
  render_phase_sql procedure_plan "$plan_sql" 0 0 "" 0 "$FINALIZE_THREADS" "$FINALIZE_WORKER_MEM_LIMIT"
  run_phase "procedure_plan" "$plan_sql" "$WORK_DB_FILE" "scope=procedure_plan;chunk_size=$PROCEDURE_PERSON_CHUNK_SIZE"

  local active=0
  local failure=0
  while IFS=$'\t' read -r chunk_id min_person_id max_person_id row_count procedure_id_start procedure_id_end; do
    [[ -n "${chunk_id:-}" ]] || continue
    local chunk_sql="$RENDER_DIR/build_cdm_procedure_${chunk_id}.sql"
    local chunk_temp_dir="$DUCKDB_TEMP_DIR/finalize_procedure_${chunk_id}"
    render_phase_sql procedure_chunk "$chunk_sql" 0 0 "" "$chunk_id" "$FINALIZE_THREADS" "$FINALIZE_WORKER_MEM_LIMIT" "$chunk_temp_dir"
    run_phase_with_temp_cleanup "$chunk_temp_dir" \
      "procedure_chunk" "$chunk_sql" "$WORK_DB_FILE" \
      "chunk_id=$chunk_id;person_range=$min_person_id-$max_person_id;row_count=$row_count;procedure_id_start=$procedure_id_start;procedure_id_end=$procedure_id_end" 1 &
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
  run_phase "procedure_assemble" "$assemble_sql" "$WORK_DB_FILE" "scope=procedure_assemble"
}

run_measurement_finalize() {
  local plan_sql="$RENDER_DIR/build_cdm_measurement_plan.sql"
  render_phase_sql measurement_plan "$plan_sql" 0 0 "" 0 "$FINALIZE_THREADS" "$FINALIZE_WORKER_MEM_LIMIT"
  run_phase "measurement_plan" "$plan_sql" "$WORK_DB_FILE" "scope=measurement_plan;chunk_size=$MEASUREMENT_PERSON_CHUNK_SIZE"

  local active=0
  local failure=0
  while IFS=$'\t' read -r source_table chunk_id min_person_id max_person_id row_count measurement_id_start measurement_id_end; do
    [[ -n "${source_table:-}" ]] || continue
    local chunk_sql="$RENDER_DIR/build_cdm_measurement_${source_table}_${chunk_id}.sql"
    local chunk_temp_dir="$DUCKDB_TEMP_DIR/finalize_measurement_${source_table}_${chunk_id}"
    render_phase_sql measurement_chunk "$chunk_sql" 0 0 "$source_table" "$chunk_id" "$FINALIZE_THREADS" "$FINALIZE_WORKER_MEM_LIMIT" "$chunk_temp_dir"
    run_phase_with_temp_cleanup "$chunk_temp_dir" \
      "measurement_chunk" "$chunk_sql" "$WORK_DB_FILE" \
      "source_table=$source_table;chunk_id=$chunk_id;person_range=$min_person_id-$max_person_id;row_count=$row_count;measurement_id_start=$measurement_id_start;measurement_id_end=$measurement_id_end" 1 &
    active=$((active + 1))
    if [[ "$active" -ge "$FINALIZE_MEASUREMENT_PARALLEL_JOBS" ]]; then
      if ! wait -n; then
        failure=1
        break
      fi
      active=$((active - 1))
    fi
  done < <(query_db "COPY (SELECT source_table, chunk_id, min_person_id, max_person_id, row_count, measurement_id_start, measurement_id_end FROM meta.resume_measurement_chunk_plan ORDER BY source_priority, chunk_id) TO '/dev/stdout' (FORMAT CSV, DELIMITER '\t', HEADER false);")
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
  run_phase "measurement_cleanup" "$cleanup_sql" "$WORK_DB_FILE" "scope=measurement_cleanup"
}

run_drug_finalize() {
  local plan_sql="$RENDER_DIR/build_cdm_drug_plan.sql"
  render_phase_sql drug_plan "$plan_sql" 0 0 "" 0 "$FINALIZE_THREADS" "$FINALIZE_WORKER_MEM_LIMIT"
  run_phase "drug_plan" "$plan_sql" "$WORK_DB_FILE" "scope=drug_plan;chunk_size=$DRUG_PERSON_CHUNK_SIZE"

  local active=0
  local failure=0
  while IFS=$'\t' read -r source_table chunk_id min_person_id max_person_id row_count drug_id_start drug_id_end; do
    [[ -n "${source_table:-}" ]] || continue
    local chunk_sql="$RENDER_DIR/build_cdm_drug_${source_table}_${chunk_id}.sql"
    local chunk_temp_dir="$DUCKDB_TEMP_DIR/finalize_drug_${source_table}_${chunk_id}"
    render_phase_sql drug_chunk "$chunk_sql" 0 0 "$source_table" "$chunk_id" "$FINALIZE_THREADS" "$FINALIZE_WORKER_MEM_LIMIT" "$chunk_temp_dir"
    run_phase_with_temp_cleanup "$chunk_temp_dir" \
      "drug_chunk" "$chunk_sql" "$WORK_DB_FILE" \
      "source_table=$source_table;chunk_id=$chunk_id;person_range=$min_person_id-$max_person_id;row_count=$row_count;drug_id_start=$drug_id_start;drug_id_end=$drug_id_end" 1 &
    active=$((active + 1))
    if [[ "$active" -ge "$FINALIZE_DRUG_PARALLEL_JOBS" ]]; then
      if ! wait -n; then
        failure=1
        break
      fi
      active=$((active - 1))
    fi
  done < <(query_db "COPY (SELECT source_table, chunk_id, min_person_id, max_person_id, row_count, drug_id_start, drug_id_end FROM meta.resume_drug_chunk_plan ORDER BY source_priority, chunk_id) TO '/dev/stdout' (FORMAT CSV, DELIMITER '\t', HEADER false);")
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
  run_phase "drug_cleanup" "$cleanup_sql" "$WORK_DB_FILE" "scope=drug_cleanup"
}

run_observation_finalize() {
  local plan_sql="$RENDER_DIR/build_cdm_observation_plan.sql"
  render_phase_sql observation_plan "$plan_sql" 0 0 "" 0 "$FINALIZE_THREADS" "$FINALIZE_WORKER_MEM_LIMIT"
  run_phase "observation_plan" "$plan_sql" "$WORK_DB_FILE" "scope=observation_plan;chunk_size=$OBSERVATION_PERSON_CHUNK_SIZE"

  local active=0
  local failure=0
  while IFS=$'\t' read -r source_table chunk_id min_person_id max_person_id row_count observation_id_start observation_id_end; do
    [[ -n "${source_table:-}" ]] || continue
    local chunk_sql="$RENDER_DIR/build_cdm_observation_${source_table}_${chunk_id}.sql"
    local chunk_temp_dir="$DUCKDB_TEMP_DIR/finalize_observation_${source_table}_${chunk_id}"
    render_phase_sql observation_chunk "$chunk_sql" 0 0 "$source_table" "$chunk_id" "$FINALIZE_THREADS" "$FINALIZE_WORKER_MEM_LIMIT" "$chunk_temp_dir"
    run_phase_with_temp_cleanup "$chunk_temp_dir" \
      "observation_chunk" "$chunk_sql" "$WORK_DB_FILE" \
      "source_table=$source_table;chunk_id=$chunk_id;person_range=$min_person_id-$max_person_id;row_count=$row_count;observation_id_start=$observation_id_start;observation_id_end=$observation_id_end" 1 &
    active=$((active + 1))
    if [[ "$active" -ge "$FINALIZE_OBSERVATION_PARALLEL_JOBS" ]]; then
      if ! wait -n; then
        failure=1
        break
      fi
      active=$((active - 1))
    fi
  done < <(query_db "COPY (SELECT source_table, chunk_id, min_person_id, max_person_id, row_count, observation_id_start, observation_id_end FROM meta.resume_observation_chunk_plan ORDER BY source_priority, chunk_id) TO '/dev/stdout' (FORMAT CSV, DELIMITER '\t', HEADER false);")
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
  run_phase "observation_cleanup" "$cleanup_sql" "$WORK_DB_FILE" "scope=observation_cleanup"
}

run_finalize_sequence() {
  local sql

  run_condition_finalize
  run_procedure_finalize
  run_measurement_finalize
  run_drug_finalize

  sql="$RENDER_DIR/build_cdm_finalize_device.sql"
  render_phase_sql device "$sql"
  run_phase "finalize_device" "$sql" "$WORK_DB_FILE" "scope=device_finalize"

  run_observation_finalize

  sql="$RENDER_DIR/build_cdm_finalize_tail.sql"
  render_phase_sql tail "$sql"
  run_phase "finalize_tail" "$sql" "$WORK_DB_FILE" "scope=death_episode_episode_event_summary"
}

###############################################################################
# Run-configuration logging
###############################################################################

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
  echo "LOG_DUCKDB_OUTPUT             : $LOG_DUCKDB_OUTPUT"
  echo "BATCH_COUNT                   : $BATCH_COUNT"
  echo "PARALLEL_BATCH_JOBS           : $PARALLEL_BATCH_JOBS"
  echo "LOG_FILE                      : $LOG_FILE"
  echo "Disk free                     :"
  df -h "$OUT_DIR" "$TEMP_DIR"
} | tee -a "$LOG_FILE"

###############################################################################
# Processing
###############################################################################

prep_sql="$RENDER_DIR/build_cdm_prep.sql"
render_phase_sql prep "$prep_sql" 0 0
run_phase "prep" "$prep_sql" "$WORK_DB_FILE" "scope=global_prep"

partition_sql="$RENDER_DIR/build_cdm_partition.sql"
render_phase_sql partition "$partition_sql" 0 0
run_phase "partition" "$partition_sql" "$WORK_DB_FILE" "scope=global_partition"

log "Checkpointing and snapshotting prepared work DB for isolated batch workers"
"$DUCKDB_BIN" "$WORK_DB_FILE" -c "CHECKPOINT;" </dev/null >>"$LOG_FILE" 2>&1
cp --reflink=auto "$WORK_DB_FILE" "$BATCH_BASE_DB_FILE"

run_parallel_batches

for subdir in batch_source_row_counts batch_emitted_row_counts batch_standard_mapped_row_counts; do
  count=$(find "$BATCH_META_OUTPUT_DIR/$subdir" -maxdepth 1 -name 'batch_*.parquet' | wc -l)
  if [[ "$count" -ne "$BATCH_COUNT" ]]; then
    log "Expected $BATCH_COUNT files in $BATCH_META_OUTPUT_DIR/$subdir, found $count"
    exit 1
  fi
done

merge_batch_meta
run_finalize_sequence

###############################################################################
# Final output placement
###############################################################################

[[ -s "$WORK_DB_FILE" ]] || { log "Expected staged database was not produced: $WORK_DB_FILE"; exit 1; }
"$DUCKDB_BIN" "$WORK_DB_FILE" -c "CHECKPOINT;" </dev/null >>"$LOG_FILE" 2>&1
[[ ! -e "$WORK_DB_FILE.wal" ]] || { log "Staged database WAL remains after checkpoint: $WORK_DB_FILE.wal"; exit 1; }
log "Replacing final database"
mv -f "$WORK_DB_FILE" "$DB_FILE"
rm -f "$DB_FILE.wal"

###############################################################################
# Final logging
###############################################################################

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

END_EPOCH="$(date +%s)"
log "build_cdm completed successfully"
log "End: $(date --iso-8601=seconds)"
log "Elapsed seconds: $((END_EPOCH - START_EPOCH))"
log "Final output: $DB_FILE (bytes=$(file_bytes "$DB_FILE"))"

