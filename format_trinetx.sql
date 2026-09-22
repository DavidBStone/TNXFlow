-- ============================================================
-- format_trinetx.sql
--
-- Template used by run_format_trinetx.sh to convert one TriNetX CSV table
-- into Parquet. The wrapper renders the placeholders below for each table.
--
-- Optimization policy:
-- - Use explicit CSV schemas supplied by the wrapper.
-- - Preserve raw date strings and existing *_yyyymm companion columns.
-- - Do not create synthetic row_id columns during formatting.
-- - Do not globally ORDER BY before writing Parquet; downstream stages perform
--   their own grouping, deduplication, and patient-batch partitioning.
-- ============================================================

PRAGMA threads=__THREADS__;
PRAGMA memory_limit='__MEMORY_LIMIT__';
PRAGMA temp_directory='__TMPDIR__';
SET max_temp_directory_size = '__MAX_TEMP_SIZE__';
SET preserve_insertion_order=false;

COPY (
  WITH src AS (
    SELECT *
    FROM read_csv(
      '__CSV__',
      header=true,
      delim=',',
      quote='"',
      columns={
__COLUMNS_SCHEMA__
      }
    )
  )
  SELECT
__SELECT_LIST__
  FROM src
) TO '__OUT_TMP__' (FORMAT PARQUET, COMPRESSION ZSTD);

SELECT count(*) AS rows_out
FROM read_parquet('__OUT_TMP__');
