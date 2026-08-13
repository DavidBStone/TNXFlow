#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="/mnt/dev/sda1/ETL_scripts/nextflow_etl"
NEXTFLOW_BIN="${NEXTFLOW_BIN:-nextflow}"

export NXF_HOME="${NXF_HOME:-$PROJECT_DIR/nextflow_home}"

mkdir -p "$PROJECT_DIR/nextflow_logs"
rm -f "$PROJECT_DIR"/nextflow_logs/nextflow.log*

cd "$PROJECT_DIR"
exec "$NEXTFLOW_BIN" \
  -log "$PROJECT_DIR/nextflow_logs/nextflow.log" \
  run "$PROJECT_DIR/main_ETL.nf" \
  -c "$PROJECT_DIR/nextflow.config" \
  -resume \
  "$@"
