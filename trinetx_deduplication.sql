-- ============================================================
-- trinetx_deduplication.sql
-- Workflow steps:
--   1. Remove row-level patient+encounter+date duplicates from encounter_tmp.
--   2. Remove patient+date duplicate encounters that are not linked to any
--      supported domain table (unlinked_encounters).
--   3. Reassign Type 2 duplicate encounters with linked domain rows
--      (reassignment_losers). Old IDs that lose every date to one survivor
--      rewrite all linked domain rows; partial old IDs rewrite date-matched
--      rows only. Date-only old IDs that lose all linked rows are removed from
--      encounter after reassignment.
--   4. Re-date Type 2 duplicate encounters with linked rows but no same-date
--      domain rows (redated_encounters).
--   Metrics. Save a compact validation summary inside deduplication.duckdb.
--
-- Any failed validation raises an error so the shell wrapper stops before
-- final cleanup.
-- ============================================================

-- These DuckDB settings control speed, memory use, and where temporary spill
-- files go if the job needs workspace while it runs.
PRAGMA threads = 16;
PRAGMA memory_limit = '460GB';
PRAGMA temp_directory = '/mnt/dev/nvme1n1p1/tmp_duckdb_trinetx_dedup';
SET preserve_insertion_order = false;

-- This variable centralizes the formatted TriNetX input directory so parquet
-- reads do not repeat the same path throughout the script. Database attach
-- paths are rendered directly by the shell wrapper for each phase.
SET VARIABLE tnx_dir = '/mnt/dev/sda1/Trinetx_2025_formatted';



-- >>> COMMON END

-- >>> DUPLICATE COUNTS START

-- Rendered once for each sparse duplicate-count view. Each process uses this worker
-- database as its primary database and only reads the duplicate-check DB.
SELECT 'Materializing Type 2 duplicate counts: __DUPLICATE_COUNT_NAME__' AS status_message;

ATTACH '__DUPCHECK_DB__' AS dupsrc (READ_ONLY);

CREATE SCHEMA IF NOT EXISTS duplicate_counts;
CREATE TABLE duplicate_counts.__DUPLICATE_COUNT_TABLE__ AS
SELECT *
FROM dupsrc.dupcheck.__DUPLICATE_COUNT_TABLE__;

SELECT CASE WHEN (
    SELECT list(column_name ORDER BY column_index)
    FROM duckdb_columns()
    WHERE database_name = current_database()
      AND schema_name = 'duplicate_counts'
      AND table_name = '__DUPLICATE_COUNT_TABLE__'
) = __DUPLICATE_COUNT_COLUMNS__
THEN 'Duplicate-count columns validated'
ELSE error('Duplicate-count column validation failed: __DUPLICATE_COUNT_NAME__') END;

SELECT CASE WHEN (SELECT COUNT(*) FROM duplicate_counts.__DUPLICATE_COUNT_TABLE__) = (
    SELECT COUNT(*) FROM (
        SELECT duplicate_group_id, patient_id, encounter_id, start_date
        FROM duplicate_counts.__DUPLICATE_COUNT_TABLE__
        GROUP BY ALL
    )
)
THEN 'Duplicate-count grain validated'
ELSE error('Duplicate-count four-column grain validation failed: __DUPLICATE_COUNT_NAME__') END;

CHECKPOINT;

-- >>> CONSOLIDATE START

-- Reconstruct only the two combined date-level totals needed by classification
-- and survivor selection. Sparse misses retain the former COALESCE-to-zero semantics.
SELECT 'Consolidating Type 2 date-level duplicate counts' AS status_message;

ATTACH '__DUPCHECK_DB__' AS dupsrc (READ_ONLY);
ATTACH '__LAB_DUPLICATE_COUNT_DB__' AS labcounts (READ_ONLY);
ATTACH '__PROCEDURE_DUPLICATE_COUNT_DB__' AS procedurecounts (READ_ONLY);
ATTACH '__DIAGNOSIS_DUPLICATE_COUNT_DB__' AS diagnosiscounts (READ_ONLY);
ATTACH '__VITALS_DUPLICATE_COUNT_DB__' AS vitalscounts (READ_ONLY);
ATTACH '__MEDICATION_DUPLICATE_COUNT_DB__' AS medicationcounts (READ_ONLY);

CREATE SCHEMA IF NOT EXISTS mapstage;
CREATE TABLE mapstage.duplicate_encounter_date_totals AS
SELECT t2.duplicate_group_id, t2.patient_id, t2.encounter_id, t2.start_date,
       (COALESCE(l.total_count, 0) + COALESCE(v.total_count, 0)
        + COALESCE(d.total_count, 0) + COALESCE(p.total_count, 0)
        + COALESCE(m.total_count, 0))::BIGINT AS total_count,
       (COALESCE(l.date_matched_row_count, 0) + COALESCE(v.date_matched_row_count, 0)
        + COALESCE(d.date_matched_row_count, 0) + COALESCE(p.date_matched_row_count, 0)
        + COALESCE(m.date_matched_row_count, 0))::BIGINT AS date_matched_row_count
FROM dupsrc.dupcheck.type_2_unique_duplicate_encounters AS t2
LEFT JOIN labcounts.duplicate_counts.type_2_lab_counts AS l USING (duplicate_group_id, patient_id, encounter_id, start_date)
LEFT JOIN vitalscounts.duplicate_counts.type_2_vitals_counts AS v USING (duplicate_group_id, patient_id, encounter_id, start_date)
LEFT JOIN diagnosiscounts.duplicate_counts.type_2_diagnosis_counts AS d USING (duplicate_group_id, patient_id, encounter_id, start_date)
LEFT JOIN procedurecounts.duplicate_counts.type_2_procedure_counts AS p USING (duplicate_group_id, patient_id, encounter_id, start_date)
LEFT JOIN medicationcounts.duplicate_counts.type_2_medication_counts AS m USING (duplicate_group_id, patient_id, encounter_id, start_date);

CHECKPOINT;

-- >>> PREP START

-- The prep phase recreates the dedup schema, materializes encounter_tmp,
-- applies Step 1 and Step 2, and classifies the complete Type 2 population.
SELECT 'Starting TriNetX deduplication build' AS status_message;

ATTACH '__STAGE_DB__' AS stagedb;
ATTACH '__DUPCHECK_DB__' AS dupsrc (READ_ONLY);

-- Start with a fresh working schema so old temporary objects from a past run
-- cannot interfere with the current one.
DROP SCHEMA IF EXISTS dedup CASCADE;
CREATE SCHEMA dedup;

-- This table leaves behind a compact summary of what changed.
CREATE OR REPLACE TABLE dedup.deduplication_validation_metrics (
    step VARCHAR,
    metric VARCHAR,
    metric_value BIGINT
);

-- ------------------------------------------------------------
-- Setup:
-- Create encounter_tmp.
-- ------------------------------------------------------------
SELECT 'Setup: materializing encounter_tmp' AS status_message;

-- Setup starts by copying encounter.parquet into a real working table.
-- A synthetic row id is added so later deletions can target exact rows even if
-- two records are otherwise identical in every visible column.
CREATE OR REPLACE TABLE dedup.encounter_tmp AS
SELECT
    ROW_NUMBER() OVER () AS encounter_tmp_row_id,
    *
FROM read_parquet(getvariable('tnx_dir') || '/encounter.parquet');

-- CHECKPOINT asks DuckDB to flush work to disk so long runs are less dependent
-- on keeping everything only in memory.
CHECKPOINT;

-- ------------------------------------------------------------
-- Step 1:
-- Remove row-level patient+encounter+date duplicates.
-- ------------------------------------------------------------
SELECT 'Step 1: removing patient+encounter+date duplicates from encounter_tmp' AS status_message;

-- Rank only the Type 1 duplicate rows. This compact staging table feeds both
-- same-type duplicate removal and cross-type priority removal.
CREATE OR REPLACE TABLE dedup.type_1_ranked AS
WITH patient_encounter_date_dupes AS (
    SELECT
        g.duplicate_group_id,
        e.*
    FROM dedup.encounter_tmp AS e
    INNER JOIN dupsrc.dupcheck.type_1_duplicate_groups AS g
        ON e.patient_id = g.patient_id
       AND e.encounter_id = g.encounter_id
       AND e.start_date = g.start_date
)
SELECT
    *,
    ROW_NUMBER() OVER (
        PARTITION BY patient_id, encounter_id, start_date, type
        ORDER BY encounter_tmp_row_id
    ) AS same_type_row_number
FROM patient_encounter_date_dupes;

-- Same-type duplicates are exact repeats within a patient+encounter+date+type
-- bucket. Keep the first row id and remove the rest.
CREATE OR REPLACE TABLE dedup.same_type_dup_rows AS
SELECT
    * EXCLUDE (same_type_row_number),
    'same_type_dup'::VARCHAR AS remove_flag
FROM dedup.type_1_ranked
WHERE same_type_row_number > 1;

-- After same-type repeats are removed, apply the encounter-type priority rule
-- and flag lower-priority rows within each duplicate group.
CREATE OR REPLACE TABLE dedup.flagged_for_removal AS
WITH keep_distinct AS (
    SELECT * EXCLUDE (same_type_row_number)
    FROM dedup.type_1_ranked
    WHERE same_type_row_number = 1
),
scored AS (
    SELECT
        kd.*,
        CASE type
            WHEN 'IMP' THEN 1
            WHEN 'NONAC' THEN 2
            WHEN 'SS' THEN 3
            WHEN 'OBSENC' THEN 4
            WHEN 'EMER' THEN 5
            WHEN 'AMB' THEN 6
            WHEN 'HH' THEN 7
            WHEN 'VR' THEN 8
            WHEN 'PRENC' THEN 9
            ELSE 999
        END AS priority_rank
    FROM keep_distinct AS kd
),
group_priority AS (
    SELECT
        duplicate_group_id,
        MIN(priority_rank) AS survivor_priority_rank
    FROM scored
    GROUP BY duplicate_group_id
),
keep_distinct_flagged AS (
    SELECT
        s.*,
        CASE
            WHEN gp.survivor_priority_rank < 999
             AND s.priority_rank > gp.survivor_priority_rank
            THEN 'remove'
            ELSE NULL
        END AS remove_flag
    FROM scored AS s
    INNER JOIN group_priority AS gp
        ON s.duplicate_group_id = gp.duplicate_group_id
)
SELECT *
FROM keep_distinct_flagged
WHERE remove_flag = 'remove';

-- Save the before/after counts that Step 1 expects to satisfy.
CREATE OR REPLACE TABLE dedup.step1_counts AS
SELECT
    (SELECT COUNT(*) FROM dedup.encounter_tmp) AS prior_row_count,
    (SELECT COUNT(*) FROM dedup.same_type_dup_rows) AS same_type_dup_count,
    (SELECT COUNT(*) FROM dedup.flagged_for_removal) AS flagged_for_removal_count;

-- First remove the extra same-type copies using the synthetic row id so only
-- the precise duplicate rows are dropped.
CREATE OR REPLACE TABLE dedup.encounter_after_same_type AS
SELECT e.*
FROM dedup.encounter_tmp AS e
ANTI JOIN dedup.same_type_dup_rows AS r
    ON e.encounter_tmp_row_id = r.encounter_tmp_row_id;

-- Next remove the rows that lost the cross-type priority decision.
CREATE OR REPLACE TABLE dedup.encounter_swap AS
SELECT e.*
FROM dedup.encounter_after_same_type AS e
ANTI JOIN dedup.flagged_for_removal AS r
    ON e.encounter_tmp_row_id = r.encounter_tmp_row_id;

-- Minimal Step 1 validation: the final encounter count must equal the original
-- count minus both categories of removals.
SELECT CASE
    WHEN (
        SELECT COUNT(*) FROM dedup.encounter_swap
    ) = (
        SELECT prior_row_count - same_type_dup_count - flagged_for_removal_count
        FROM dedup.step1_counts
    )
    THEN 'Step 1 final row count validation passed'
    ELSE error(
        'Step 1 validation failed: final encounter_tmp row count does not match expectation.'
    )
END AS status_message;

-- Record the compact Step 1 metric.
INSERT INTO dedup.deduplication_validation_metrics
SELECT
    'step_1',
    'step_1_encounter_rows_removed',
    same_type_dup_count + flagged_for_removal_count
FROM dedup.step1_counts;

-- Replace the old working encounter table with the cleaned version and drop
-- temporary Step 1 tables that are no longer needed for the next step.
DROP TABLE dedup.encounter_tmp;
ALTER TABLE dedup.encounter_swap RENAME TO encounter_tmp;
DROP TABLE dedup.type_1_ranked;
DROP TABLE dedup.encounter_after_same_type;
DROP TABLE dedup.same_type_dup_rows;
DROP TABLE dedup.flagged_for_removal;

-- Save progress after finishing the first major deduplication rule.
CHECKPOINT;

-- ------------------------------------------------------------
-- Step 2:
-- Remove patient+date duplicate encounters that are not linked to any
-- supported domain table (unlinked_encounters).
-- ------------------------------------------------------------
SELECT 'Step 2: removing unlinked_encounters' AS status_message;

-- The preceding duplicate-count phases wrote compact date-level totals to the stage DB.
CREATE SCHEMA IF NOT EXISTS stagedb.mapstage;
DROP TABLE IF EXISTS stagedb.mapstage.duplicate_encounter_classification;
DROP TABLE IF EXISTS stagedb.mapstage.duplicate_encounter_date_counts;

CREATE TABLE stagedb.mapstage.duplicate_encounter_date_counts AS
SELECT
    e.patient_id,
    e.encounter_id,
    COUNT(DISTINCT e.start_date)::BIGINT AS surviving_start_date_count
FROM dedup.encounter_tmp AS e
INNER JOIN (
    SELECT DISTINCT patient_id, encounter_id
    FROM dupsrc.dupcheck.type_2_unique_duplicate_encounters
) AS d
    ON e.patient_id = d.patient_id
   AND e.encounter_id = d.encounter_id
GROUP BY
    e.patient_id,
    e.encounter_id;

-- Assign each patient+encounter_id to exactly one duplicate bucket. Step 3 uses
-- reassign for encounter IDs with one surviving start_date, where all linked
-- domain rows can safely move to the survivor. It uses reassign_dateonly when an
-- encounter ID has multiple surviving start_dates, preserving the original
-- date-matched rewrite guard.
CREATE TABLE stagedb.mapstage.duplicate_encounter_classification AS
WITH encounter_counts AS (
    SELECT
        patient_id,
        encounter_id,
        SUM(total_count)::BIGINT AS linked_row_count,
        SUM(date_matched_row_count)::BIGINT AS date_matched_row_count
    FROM stagedb.mapstage.duplicate_encounter_date_totals
    GROUP BY
        patient_id,
        encounter_id
)
SELECT
    c.patient_id,
    c.encounter_id,
    c.linked_row_count,
    c.date_matched_row_count,
    COALESCE(d.surviving_start_date_count, 0)::BIGINT AS surviving_start_date_count,
    CASE
        WHEN c.date_matched_row_count > 0
         AND COALESCE(d.surviving_start_date_count, 0) = 1 THEN 'reassign'
        WHEN c.date_matched_row_count > 0 THEN 'reassign_dateonly'
        WHEN c.linked_row_count > 0 THEN 'redate'
        ELSE 'unlinked'
    END AS duplicate_bucket
FROM encounter_counts AS c
LEFT JOIN stagedb.mapstage.duplicate_encounter_date_counts AS d
    ON c.patient_id = d.patient_id
   AND c.encounter_id = d.encounter_id;

-- Type 2 duplicate encounters with no linked rows in any supported domain can
-- be removed from encounter only.
CREATE OR REPLACE TABLE dedup.unlinked_encounters AS
SELECT DISTINCT
    patient_id,
    encounter_id
FROM stagedb.mapstage.duplicate_encounter_classification
WHERE duplicate_bucket = 'unlinked';

CREATE OR REPLACE TABLE dedup.step2_counts AS
SELECT
    (SELECT COUNT(*) FROM dedup.encounter_tmp) AS prior_row_count,
    (
        SELECT COUNT(*)
        FROM dedup.encounter_tmp AS e
        INNER JOIN dedup.unlinked_encounters AS n
            ON e.patient_id = n.patient_id
           AND e.encounter_id = n.encounter_id
    ) AS rows_removed;

CREATE OR REPLACE TABLE dedup.encounter_swap AS
SELECT e.*
FROM dedup.encounter_tmp AS e
ANTI JOIN dedup.unlinked_encounters AS n
    ON e.patient_id = n.patient_id
   AND e.encounter_id = n.encounter_id;

-- Minimal Step 2 validation: the final encounter count must equal the prior
-- count minus the rows matched for unlinked encounter removal.
SELECT CASE
    WHEN (
        SELECT COUNT(*) FROM dedup.encounter_swap
    ) = (
        SELECT prior_row_count - rows_removed
        FROM dedup.step2_counts
    )
    THEN 'Step 2 final row count validation passed'
    ELSE error(
        'Step 2 validation failed: final encounter_tmp row count does not match expectation.'
    )
END AS status_message;

INSERT INTO dedup.deduplication_validation_metrics
SELECT
    'step_2',
    'step_2_encounter_rows_removed',
    rows_removed
FROM dedup.step2_counts;

DROP TABLE dedup.encounter_tmp;
ALTER TABLE dedup.encounter_swap RENAME TO encounter_tmp;

CHECKPOINT;

-- >>> MAP START

SELECT 'Step 3: building reassignment_losers and domain rewrite maps' AS status_message;

ATTACH '__DUPCHECK_DB__' AS dupsrc (READ_ONLY);
ATTACH '__STAGE_DB__' AS stagedb;
ATTACH '__LAB_DUPLICATE_COUNT_DB__' AS labcounts (READ_ONLY);
ATTACH '__PROCEDURE_DUPLICATE_COUNT_DB__' AS procedurecounts (READ_ONLY);
ATTACH '__DIAGNOSIS_DUPLICATE_COUNT_DB__' AS diagnosiscounts (READ_ONLY);
ATTACH '__VITALS_DUPLICATE_COUNT_DB__' AS vitalscounts (READ_ONLY);
ATTACH '__MEDICATION_DUPLICATE_COUNT_DB__' AS medicationcounts (READ_ONLY);

CREATE SCHEMA IF NOT EXISTS stagedb.mapstage;
-- Prep leaves compact totals and classification in the stage database.

DROP TABLE IF EXISTS stagedb.mapstage.reassignment_candidates;
DROP TABLE IF EXISTS stagedb.mapstage.reassignment_survivors;
DROP TABLE IF EXISTS stagedb.mapstage.reassignment_scope;
DROP TABLE IF EXISTS stagedb.mapstage.redate_candidates;
DROP TABLE IF EXISTS dedup.reassignment_losers;
DROP TABLE IF EXISTS dedup.encounter_swap;
DROP TABLE IF EXISTS dedup.encounter_after_dateonly_cleanup;
DROP TABLE IF EXISTS dedup.step3_counts;
DROP TABLE IF EXISTS dedup.dateonly_cleanup_counts;
DROP TABLE IF EXISTS dedup.domain_redate_extrema;
DROP TABLE IF EXISTS dedup.old_id_not_linked;
DROP TABLE IF EXISTS stagedb.mapstage.lab_result_rewrite_map;
DROP TABLE IF EXISTS stagedb.mapstage.medication_drug_rewrite_map;
DROP TABLE IF EXISTS stagedb.mapstage.medication_ingredient_rewrite_map;
DROP TABLE IF EXISTS stagedb.mapstage.vitals_rewrite_map;
DROP TABLE IF EXISTS stagedb.mapstage.diagnosis_rewrite_map;
DROP TABLE IF EXISTS stagedb.mapstage.procedure_rewrite_map;
DROP TABLE IF EXISTS dedup.lab_result_dedup;
DROP TABLE IF EXISTS dedup.medication_drug_dedup;
DROP TABLE IF EXISTS dedup.medication_ingredient_dedup;
DROP TABLE IF EXISTS dedup.vitals_dedup;
DROP TABLE IF EXISTS dedup.diagnosis_dedup;
DROP TABLE IF EXISTS dedup.procedure_dedup;

-- Step 3 reassigns Type 2 duplicate encounters with date-matched domain rows.
-- reassign rewrites all linked rows for patient+encounter_id; reassign_dateonly
-- keeps the original patient+encounter_id+date rewrite guard.
CREATE TABLE stagedb.mapstage.reassignment_candidates AS
SELECT
    d.duplicate_group_id,
    d.patient_id,
    d.encounter_id,
    d.start_date,
    d.total_count,
    COALESCE(l.lab_result_has_rows, false) AS lab_result_has_rows,
    COALESCE(v.vitals_has_rows, false) AS vitals_has_rows,
    COALESCE(dx.diagnosis_has_rows, false) AS diagnosis_has_rows,
    COALESCE(px.procedure_has_rows, false) AS procedure_has_rows,
    COALESCE(m.medication_drug_has_rows, false) AS medication_drug_has_rows,
    COALESCE(m.medication_ingredient_has_rows, false) AS medication_ingredient_has_rows,
    c.duplicate_bucket
FROM stagedb.mapstage.duplicate_encounter_date_totals AS d
INNER JOIN stagedb.mapstage.duplicate_encounter_classification AS c
    ON d.patient_id = c.patient_id
   AND d.encounter_id = c.encounter_id
LEFT JOIN labcounts.duplicate_counts.type_2_lab_counts AS l
    ON d.duplicate_group_id = l.duplicate_group_id
   AND d.patient_id = l.patient_id
   AND d.encounter_id = l.encounter_id
   AND d.start_date = l.start_date
LEFT JOIN vitalscounts.duplicate_counts.type_2_vitals_counts AS v
    ON d.duplicate_group_id = v.duplicate_group_id
   AND d.patient_id = v.patient_id
   AND d.encounter_id = v.encounter_id
   AND d.start_date = v.start_date
LEFT JOIN diagnosiscounts.duplicate_counts.type_2_diagnosis_counts AS dx
    ON d.duplicate_group_id = dx.duplicate_group_id
   AND d.patient_id = dx.patient_id
   AND d.encounter_id = dx.encounter_id
   AND d.start_date = dx.start_date
LEFT JOIN procedurecounts.duplicate_counts.type_2_procedure_counts AS px
    ON d.duplicate_group_id = px.duplicate_group_id
   AND d.patient_id = px.patient_id
   AND d.encounter_id = px.encounter_id
   AND d.start_date = px.start_date
LEFT JOIN medicationcounts.duplicate_counts.type_2_medication_counts AS m
    ON d.duplicate_group_id = m.duplicate_group_id
   AND d.patient_id = m.patient_id
   AND d.encounter_id = m.encounter_id
   AND d.start_date = m.start_date
WHERE c.duplicate_bucket IN ('reassign', 'reassign_dateonly')
  AND d.total_count > 0
  AND d.date_matched_row_count > 0;

CREATE TABLE stagedb.mapstage.reassignment_survivors AS
SELECT
    duplicate_group_id,
    arg_max(encounter_id, total_count) AS new_encounter_id
FROM stagedb.mapstage.reassignment_candidates
GROUP BY duplicate_group_id;

CREATE TABLE dedup.reassignment_losers AS
SELECT DISTINCT
    c.patient_id,
    c.start_date,
    c.encounter_id AS old_encounter_id,
    s.new_encounter_id
FROM stagedb.mapstage.reassignment_candidates AS c
INNER JOIN stagedb.mapstage.reassignment_survivors AS s
    ON c.duplicate_group_id = s.duplicate_group_id
WHERE c.encounter_id <> s.new_encounter_id;

-- Refine the rewrite mode after we know exactly which old encounter rows are
-- being removed. If every surviving date for an old ID is removed and all
-- removed dates point to one survivor, all domain rows can move safely.
-- Otherwise, keep the date guard to protect unrelated dates for the old ID.
CREATE TABLE stagedb.mapstage.reassignment_scope AS
SELECT
    r.patient_id,
    r.old_encounter_id,
    COUNT(DISTINCT r.start_date)::BIGINT AS removed_start_date_count,
    MAX(c.surviving_start_date_count)::BIGINT AS surviving_start_date_count,
    COUNT(DISTINCT r.new_encounter_id)::BIGINT AS new_encounter_id_count,
    CASE
        WHEN COUNT(DISTINCT r.start_date) = MAX(c.surviving_start_date_count)
         AND COUNT(DISTINCT r.new_encounter_id) = 1
        THEN 'reassign'
        ELSE 'reassign_dateonly'
    END AS reassignment_scope
FROM dedup.reassignment_losers AS r
INNER JOIN stagedb.mapstage.duplicate_encounter_classification AS c
    ON r.patient_id = c.patient_id
   AND r.old_encounter_id = c.encounter_id
GROUP BY
    r.patient_id,
    r.old_encounter_id;

CREATE TABLE dedup.encounter_swap AS
SELECT e.*
FROM dedup.encounter_tmp AS e
ANTI JOIN dedup.reassignment_losers AS r
    ON e.patient_id = r.patient_id
   AND e.start_date = r.start_date
   AND e.encounter_id = r.old_encounter_id;

CREATE TABLE stagedb.mapstage.lab_result_rewrite_map AS
SELECT DISTINCT
    c.patient_id,
    CASE WHEN rs.reassignment_scope = 'reassign_dateonly' THEN c.start_date ELSE NULL END AS start_date,
    c.encounter_id AS old_encounter_id,
    s.new_encounter_id,
    rs.reassignment_scope
FROM stagedb.mapstage.reassignment_candidates AS c
INNER JOIN labcounts.duplicate_counts.type_2_lab_counts AS e
    USING (duplicate_group_id, patient_id, encounter_id, start_date)
INNER JOIN stagedb.mapstage.reassignment_survivors AS s
    ON c.duplicate_group_id = s.duplicate_group_id
INNER JOIN stagedb.mapstage.reassignment_scope AS rs
    ON c.patient_id = rs.patient_id
   AND c.encounter_id = rs.old_encounter_id
WHERE c.encounter_id <> s.new_encounter_id
  AND e.lab_result_has_rows;

CREATE TABLE stagedb.mapstage.medication_drug_rewrite_map AS
SELECT DISTINCT
    c.patient_id,
    CASE WHEN rs.reassignment_scope = 'reassign_dateonly' THEN c.start_date ELSE NULL END AS start_date,
    c.encounter_id AS old_encounter_id,
    s.new_encounter_id,
    rs.reassignment_scope
FROM stagedb.mapstage.reassignment_candidates AS c
INNER JOIN medicationcounts.duplicate_counts.type_2_medication_counts AS e
    USING (duplicate_group_id, patient_id, encounter_id, start_date)
INNER JOIN stagedb.mapstage.reassignment_survivors AS s
    ON c.duplicate_group_id = s.duplicate_group_id
INNER JOIN stagedb.mapstage.reassignment_scope AS rs
    ON c.patient_id = rs.patient_id
   AND c.encounter_id = rs.old_encounter_id
WHERE c.encounter_id <> s.new_encounter_id
  AND e.medication_drug_has_rows;

CREATE TABLE stagedb.mapstage.medication_ingredient_rewrite_map AS
SELECT DISTINCT
    c.patient_id,
    CASE WHEN rs.reassignment_scope = 'reassign_dateonly' THEN c.start_date ELSE NULL END AS start_date,
    c.encounter_id AS old_encounter_id,
    s.new_encounter_id,
    rs.reassignment_scope
FROM stagedb.mapstage.reassignment_candidates AS c
INNER JOIN medicationcounts.duplicate_counts.type_2_medication_counts AS e
    USING (duplicate_group_id, patient_id, encounter_id, start_date)
INNER JOIN stagedb.mapstage.reassignment_survivors AS s
    ON c.duplicate_group_id = s.duplicate_group_id
INNER JOIN stagedb.mapstage.reassignment_scope AS rs
    ON c.patient_id = rs.patient_id
   AND c.encounter_id = rs.old_encounter_id
WHERE c.encounter_id <> s.new_encounter_id
  AND e.medication_ingredient_has_rows;

CREATE TABLE stagedb.mapstage.vitals_rewrite_map AS
SELECT DISTINCT
    c.patient_id,
    CASE WHEN rs.reassignment_scope = 'reassign_dateonly' THEN c.start_date ELSE NULL END AS start_date,
    c.encounter_id AS old_encounter_id,
    s.new_encounter_id,
    rs.reassignment_scope
FROM stagedb.mapstage.reassignment_candidates AS c
INNER JOIN vitalscounts.duplicate_counts.type_2_vitals_counts AS e
    USING (duplicate_group_id, patient_id, encounter_id, start_date)
INNER JOIN stagedb.mapstage.reassignment_survivors AS s
    ON c.duplicate_group_id = s.duplicate_group_id
INNER JOIN stagedb.mapstage.reassignment_scope AS rs
    ON c.patient_id = rs.patient_id
   AND c.encounter_id = rs.old_encounter_id
WHERE c.encounter_id <> s.new_encounter_id
  AND e.vitals_has_rows;

CREATE TABLE stagedb.mapstage.diagnosis_rewrite_map AS
SELECT DISTINCT
    c.patient_id,
    CASE WHEN rs.reassignment_scope = 'reassign_dateonly' THEN c.start_date ELSE NULL END AS start_date,
    c.encounter_id AS old_encounter_id,
    s.new_encounter_id,
    rs.reassignment_scope
FROM stagedb.mapstage.reassignment_candidates AS c
INNER JOIN diagnosiscounts.duplicate_counts.type_2_diagnosis_counts AS e
    USING (duplicate_group_id, patient_id, encounter_id, start_date)
INNER JOIN stagedb.mapstage.reassignment_survivors AS s
    ON c.duplicate_group_id = s.duplicate_group_id
INNER JOIN stagedb.mapstage.reassignment_scope AS rs
    ON c.patient_id = rs.patient_id
   AND c.encounter_id = rs.old_encounter_id
WHERE c.encounter_id <> s.new_encounter_id
  AND e.diagnosis_has_rows;

CREATE TABLE stagedb.mapstage.procedure_rewrite_map AS
SELECT DISTINCT
    c.patient_id,
    CASE WHEN rs.reassignment_scope = 'reassign_dateonly' THEN c.start_date ELSE NULL END AS start_date,
    c.encounter_id AS old_encounter_id,
    s.new_encounter_id,
    rs.reassignment_scope
FROM stagedb.mapstage.reassignment_candidates AS c
INNER JOIN procedurecounts.duplicate_counts.type_2_procedure_counts AS e
    USING (duplicate_group_id, patient_id, encounter_id, start_date)
INNER JOIN stagedb.mapstage.reassignment_survivors AS s
    ON c.duplicate_group_id = s.duplicate_group_id
INNER JOIN stagedb.mapstage.reassignment_scope AS rs
    ON c.patient_id = rs.patient_id
   AND c.encounter_id = rs.old_encounter_id
WHERE c.encounter_id <> s.new_encounter_id
  AND e.procedure_has_rows;

-- Step 4 candidates are linked Type 2 encounters classified as redate. The
-- original encounter start_date is retained so the correct encounter row can be
-- updated later.
CREATE TABLE stagedb.mapstage.redate_candidates AS
SELECT DISTINCT
    d.patient_id,
    d.encounter_id,
    d.start_date AS original_start_date,
    e.end_date AS original_end_date
FROM stagedb.mapstage.duplicate_encounter_date_totals AS d
INNER JOIN stagedb.mapstage.duplicate_encounter_classification AS c
    ON d.patient_id = c.patient_id
   AND d.encounter_id = c.encounter_id
INNER JOIN dedup.encounter_swap AS e
    ON d.patient_id = e.patient_id
   AND d.encounter_id = e.encounter_id
   AND d.start_date = e.start_date
WHERE c.duplicate_bucket = 'redate'
  AND d.total_count > 0
  AND d.date_matched_row_count = 0;

CREATE TABLE dedup.domain_redate_extrema (
    patient_id VARCHAR,
    encounter_id VARCHAR,
    original_start_date VARCHAR,
    domain_name VARCHAR,
    min_event_date VARCHAR,
    max_event_date VARCHAR
);

CREATE TABLE dedup.step3_counts AS
SELECT
    (SELECT COUNT(*) FROM dedup.encounter_tmp)::BIGINT AS encounter_prior_row_count,
    (
        SELECT COUNT(*)
        FROM dedup.encounter_tmp AS e
        INNER JOIN dedup.reassignment_losers AS r
            ON e.patient_id = r.patient_id
           AND e.start_date = r.start_date
           AND e.encounter_id = r.old_encounter_id
    )::BIGINT AS reassignment_loser_row_removal_count;

CHECKPOINT;

-- >>> DOMAIN START

-- >>> DOMAIN TEMPLATE START
-- Rendered once per domain by run_trinetx_deduplication.sh.
-- The wrapper replaces these tokens for each worker:
--   __DOMAIN_NAME__      -> logical domain label, e.g. lab_result
--   __DOMAIN_PARQUET__   -> source parquet filename, e.g. lab_result.parquet
--   __DOMAIN_MAP__       -> staged bucket-aware rewrite map table
--   __DOMAIN_DEDUP__     -> output dedup table written by this domain worker
--   __DOMAIN_DATE_COL__  -> domain event date column used for date-only rewrite
--
-- This is where domain encounter_id reassignment actually happens:
--   reassign rows are rewritten by patient_id + old encounter_id.
--   reassign_dateonly rows are rewritten by patient_id + old encounter_id
--   + event_date=start_date.
--
-- This is also where Step 4 re-date extrema are collected:
--   for redated_encounters candidates, min/max domain dates are collected by
--   patient_id + encounter_id, deliberately ignoring original_start_date.
SELECT 'Step 3 domain rewrite and Step 4 re-date extrema: __DOMAIN_NAME__' AS status_message;

ATTACH '__STAGE_DB__' AS mapsrc (READ_ONLY);

CREATE SCHEMA IF NOT EXISTS domainswap;
DROP TABLE IF EXISTS domainswap.__DOMAIN_DEDUP__;
DROP TABLE IF EXISTS domainswap.domain_redate_extrema;

CREATE TABLE domainswap.__DOMAIN_DEDUP__ AS
SELECT d.* REPLACE (
    COALESCE(all_rows.new_encounter_id, date_only.new_encounter_id, d.encounter_id) AS encounter_id
)
FROM read_parquet(getvariable('tnx_dir') || '/__DOMAIN_PARQUET__') AS d
LEFT JOIN mapsrc.mapstage.__DOMAIN_MAP__ AS all_rows
    ON d.patient_id = all_rows.patient_id
   AND d.encounter_id = all_rows.old_encounter_id
   AND all_rows.reassignment_scope = 'reassign'
LEFT JOIN mapsrc.mapstage.__DOMAIN_MAP__ AS date_only
    ON d.patient_id = date_only.patient_id
   AND d.encounter_id = date_only.old_encounter_id
   AND d.__DOMAIN_DATE_COL__ = date_only.start_date
   AND date_only.reassignment_scope = 'reassign_dateonly';

CREATE TABLE domainswap.domain_redate_extrema AS
SELECT
    r.patient_id,
    r.encounter_id,
    r.original_start_date,
    '__DOMAIN_NAME__'::VARCHAR AS domain_name,
    MIN(d.__DOMAIN_DATE_COL__) AS min_event_date,
    MAX(d.__DOMAIN_DATE_COL__) AS max_event_date
FROM domainswap.__DOMAIN_DEDUP__ AS d
INNER JOIN mapsrc.mapstage.redate_candidates AS r
    ON d.patient_id = r.patient_id
   AND d.encounter_id = r.encounter_id
WHERE d.__DOMAIN_DATE_COL__ IS NOT NULL
GROUP BY
    r.patient_id,
    r.encounter_id,
    r.original_start_date;

SELECT 'Step 3 domain rewrite complete: __DOMAIN_NAME__' AS status_message;

CHECKPOINT;
-- >>> DOMAIN TEMPLATE END

-- >>> MERGE START

-- >>> MERGE TEMPLATE START
-- Rendered once per domain by run_trinetx_deduplication.sh.
-- This is where each isolated domain worker DB is merged back into the final
-- deduplication DB. It brings back both the rewritten domain table and the
-- Step 4 re-date extrema collected by that worker.
SELECT 'Step 3/4 merge domain: __DOMAIN_NAME__' AS status_message;

ATTACH '__DOMAIN_DB__' AS domainsrc (READ_ONLY);

DROP TABLE IF EXISTS dedup.__DOMAIN_DEDUP__;
CREATE TABLE dedup.__DOMAIN_DEDUP__ AS
SELECT *
FROM domainsrc.domainswap.__DOMAIN_DEDUP__;

DELETE FROM dedup.domain_redate_extrema
WHERE domain_name = '__DOMAIN_NAME__';

INSERT INTO dedup.domain_redate_extrema
SELECT patient_id, encounter_id, original_start_date, domain_name, min_event_date, max_event_date
FROM domainsrc.domainswap.domain_redate_extrema;

CHECKPOINT;
-- >>> MERGE TEMPLATE END

-- >>> FINALIZE START

ATTACH '__STAGE_DB__' AS stagedb;

SELECT 'Step 3: cleaning date-only old IDs and recording metrics' AS status_message;

-- Edge cleanup for date-only reassignments:
-- if the date-matched rewrite accounts for all linked rows on an old encounter
-- ID, but an old-ID encounter row remains, remove that now-unlinked old ID
-- before Step 4 redating. This uses the already materialized duplicate counts
-- instead of rescanning the rewritten domain tables.
CREATE OR REPLACE TABLE dedup.old_id_not_linked AS
WITH old_id_total_linked AS (
    SELECT
        d.patient_id,
        d.encounter_id AS old_encounter_id,
        -- total_count is repeated across duplicate-date rows for the same old
        -- encounter ID, so use MAX rather than summing it.
        MAX(d.total_count)::BIGINT AS total_linked_count
    FROM stagedb.mapstage.duplicate_encounter_date_totals AS d
    INNER JOIN stagedb.mapstage.reassignment_scope AS s
        ON d.patient_id = s.patient_id
       AND d.encounter_id = s.old_encounter_id
    WHERE s.reassignment_scope = 'reassign_dateonly'
    GROUP BY
        d.patient_id,
        d.encounter_id
),
old_id_rewritten AS (
    SELECT
        r.patient_id,
        r.old_encounter_id,
        SUM(d.date_matched_row_count)::BIGINT AS rewritten_count
    FROM dedup.reassignment_losers AS r
    INNER JOIN stagedb.mapstage.duplicate_encounter_date_totals AS d
        ON r.patient_id = d.patient_id
       AND r.old_encounter_id = d.encounter_id
       AND r.start_date = d.start_date
    GROUP BY
        r.patient_id,
        r.old_encounter_id
)
SELECT
    t.patient_id,
    t.old_encounter_id AS encounter_id
FROM old_id_total_linked AS t
INNER JOIN old_id_rewritten AS rw
    ON t.patient_id = rw.patient_id
   AND t.old_encounter_id = rw.old_encounter_id
WHERE rw.rewritten_count >= t.total_linked_count;

CREATE OR REPLACE TABLE dedup.dateonly_cleanup_counts AS
SELECT
    (
        SELECT COUNT(*)
        FROM dedup.encounter_swap AS e
        INNER JOIN dedup.old_id_not_linked AS n
            ON e.patient_id = n.patient_id
           AND e.encounter_id = n.encounter_id
    )::BIGINT AS dateonly_unlinked_encounter_row_removal_count;

CREATE OR REPLACE TABLE dedup.encounter_after_dateonly_cleanup AS
SELECT e.*
FROM dedup.encounter_swap AS e
ANTI JOIN dedup.old_id_not_linked AS n
    ON e.patient_id = n.patient_id
   AND e.encounter_id = n.encounter_id;

DROP TABLE dedup.encounter_swap;
ALTER TABLE dedup.encounter_after_dateonly_cleanup RENAME TO encounter_swap;

-- Minimal Step 3 validation: the final Step 3 encounter count must equal the
-- prior count minus reassignment loser rows and date-only cleanup rows.
SELECT CASE
    WHEN (SELECT COUNT(*) FROM dedup.encounter_swap)
       = (
           SELECT
               encounter_prior_row_count
             - reassignment_loser_row_removal_count
             - dateonly_unlinked_encounter_row_removal_count
           FROM dedup.step3_counts
           CROSS JOIN dedup.dateonly_cleanup_counts
       )
    THEN 'Step 3 final row-count validation passed'
    ELSE error('Step 3 validation failed: final encounter count does not match reassignment and cleanup removals.')
END AS status_message;

INSERT INTO dedup.deduplication_validation_metrics
SELECT
    'step_3',
    'step_3_encounter_rows_removed',
    reassignment_loser_row_removal_count
      + dateonly_unlinked_encounter_row_removal_count
FROM dedup.step3_counts
CROSS JOIN dedup.dateonly_cleanup_counts;

-- ------------------------------------------------------------
-- Step 4:
-- Re-date Type 2 duplicate encounters with linked rows but no same-date domain
-- rows (redated_encounters).
-- ------------------------------------------------------------
SELECT 'Step 4: building and applying redated_encounters' AS status_message;

CREATE OR REPLACE TABLE dedup.redated_encounters AS
SELECT
    c.patient_id,
    c.encounter_id,
    c.original_start_date,
    c.original_end_date,
    MIN(e.min_event_date) AS corrected_start_date,
    MAX(e.max_event_date) AS corrected_end_date
FROM stagedb.mapstage.redate_candidates AS c
INNER JOIN dedup.domain_redate_extrema AS e
    ON c.patient_id = e.patient_id
   AND c.encounter_id = e.encounter_id
   AND c.original_start_date = e.original_start_date
WHERE e.min_event_date IS NOT NULL
  AND e.max_event_date IS NOT NULL
GROUP BY
    c.patient_id,
    c.encounter_id,
    c.original_start_date,
    c.original_end_date;

CREATE OR REPLACE TABLE dedup.step4_counts AS
SELECT
    (SELECT COUNT(*) FROM dedup.encounter_swap)::BIGINT AS encounter_prior_row_count,
    (SELECT COUNT(*) FROM dedup.redated_encounters)::BIGINT AS redated_encounter_count;

CREATE OR REPLACE TABLE dedup.encounter_after_redate AS
SELECT e.* REPLACE (
    COALESCE(r.corrected_start_date, e.start_date) AS start_date,
    COALESCE(r.corrected_end_date, e.end_date) AS end_date
)
FROM dedup.encounter_swap AS e
LEFT JOIN dedup.redated_encounters AS r
    ON e.patient_id = r.patient_id
   AND e.encounter_id = r.encounter_id
   AND e.start_date = r.original_start_date;

SELECT CASE
    WHEN (SELECT COUNT(*) FROM dedup.encounter_after_redate)
       = (SELECT encounter_prior_row_count FROM dedup.step4_counts)
    THEN 'Step 4 encounter row-count validation passed'
    ELSE error('Step 4 validation failed: re-dating changed encounter row count.')
END AS status_message;

DROP TABLE dedup.encounter_swap;
DROP TABLE dedup.encounter_tmp;
ALTER TABLE dedup.encounter_after_redate RENAME TO encounter_dedup;

INSERT INTO dedup.deduplication_validation_metrics
SELECT
    'step_4',
    'step_4_encounter_rows_redated',
    redated_encounter_count
FROM dedup.step4_counts;

INSERT INTO dedup.deduplication_validation_metrics
SELECT 'final', metric, metric_value
FROM (
    SELECT
        'total_encounter_rows_changed' AS metric,
        COALESCE(SUM(metric_value), 0)::BIGINT AS metric_value
    FROM dedup.deduplication_validation_metrics
    WHERE metric IN (
        'step_4_encounter_rows_redated'
    )
    UNION ALL
    SELECT
        'total_encounter_rows_removed',
        COALESCE(SUM(metric_value), 0)::BIGINT
    FROM dedup.deduplication_validation_metrics
    WHERE metric IN (
        'step_1_encounter_rows_removed',
        'step_2_encounter_rows_removed',
        'step_3_encounter_rows_removed'
    )
) AS m;

CREATE OR REPLACE TABLE dedup.duplicate_encounter_classification AS
SELECT *
FROM stagedb.mapstage.duplicate_encounter_classification;

DROP SCHEMA IF EXISTS stagedb.mapstage CASCADE;
CHECKPOINT;

SELECT 'TriNetX deduplication SQL completed successfully' AS status_message;
