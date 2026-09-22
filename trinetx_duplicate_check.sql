-- ============================================================
-- trinetx_duplicate_check.sql
--
-- What this script does, in plain language:
-- 1. Opens the already formatted TriNetX parquet files in DuckDB.
-- 2. Builds a clean working schema called dupcheck for this run.
-- 3. Searches for three different encounter duplication patterns:
--    - Type 1: exact repeats of patient_id + encounter_id + start_date
--    - Type 2: same patient_id + start_date, but multiple encounter_id values
--    - Type 3: same encounter_id attached to multiple patient_id values
-- 4. For Type 2, checks whether the duplicate encounters are linked to
--    downstream clinical domains, and whether those linked rows occur on the
--    same date as the encounter row being evaluated.
-- 5. Builds summary statistics and prints them at the end of the wrapper log.
--
-- How to interpret the objects this script creates:
-- - duplicate_groups tables: one row per duplicate group
-- - type_*_duplicate_groups tables: one row per retained duplicate group
-- - type_2_unique_duplicate_encounters: complete Type 2 encounter/date population
-- - type_2_*_counts views: sparse domain linkage counts used by dedup
-- - summary_statistics: the overall dashboard across the retained duplicate rules
--
-- This file is intentionally heavily commented so someone unfamiliar with
-- SQL can still follow the workflow conceptually.
-- ============================================================

-- Runtime tuning for DuckDB. The wrapper can override these settings when it
-- prepares the final SQL for a specific machine or environment.
PRAGMA threads=48;
PRAGMA memory_limit='460GB';
PRAGMA temp_directory='__TEMP_DIR__';
SET max_temp_directory_size = '__MAX_TEMP_SIZE__';
SET preserve_insertion_order=false;

-- Path to the formatted TriNetX parquet. The shell wrapper replaces this value
-- at runtime so the SQL template can be reused by the wrapper.
SET VARIABLE tnx_dir = '__TNX_DIR__';

-- Start with a clean working schema so reruns do not accidentally reuse
-- tables from a previous execution.
DROP SCHEMA IF EXISTS dupcheck CASCADE;
CREATE SCHEMA dupcheck;

-- Register each formatted parquet file as a DuckDB view. This gives the rest
-- of the script stable names to query without duplicating the parquet data.
CREATE OR REPLACE VIEW dupcheck.encounter AS
SELECT *
FROM parquet_scan(getvariable('tnx_dir') || '/encounter.parquet');

CREATE OR REPLACE VIEW dupcheck.lab_result AS
SELECT *
FROM parquet_scan(getvariable('tnx_dir') || '/lab_result.parquet');

CREATE OR REPLACE VIEW dupcheck.vitals_signs AS
SELECT *
FROM parquet_scan(getvariable('tnx_dir') || '/vitals_signs.parquet');

CREATE OR REPLACE VIEW dupcheck.medication_drug AS
SELECT *
FROM parquet_scan(getvariable('tnx_dir') || '/medication_drug.parquet');

CREATE OR REPLACE VIEW dupcheck.medication_ingredient AS
SELECT *
FROM parquet_scan(getvariable('tnx_dir') || '/medication_ingredient.parquet');

CREATE OR REPLACE VIEW dupcheck.diagnosis AS
SELECT *
FROM parquet_scan(getvariable('tnx_dir') || '/diagnosis.parquet');

CREATE OR REPLACE VIEW dupcheck.procedure AS
SELECT *
FROM parquet_scan(getvariable('tnx_dir') || '/procedure.parquet');

-- ------------------------------------------------------------
-- Type 1:
-- Exact repeats of patient_id + encounter_id + start_date.
-- ------------------------------------------------------------

-- Collapse encounter rows down to one row per
-- patient_id + encounter_id + start_date combination, then keep only the
-- combinations that occur more than once.
CREATE OR REPLACE TABLE dupcheck.type_1_duplicate_groups AS
WITH grouped AS (
    SELECT
        patient_id,
        encounter_id,
        start_date,
        COUNT(*) AS duplicate_group_row_count
    FROM dupcheck.encounter
    GROUP BY
        patient_id,
        encounter_id,
        start_date
    HAVING COUNT(*) > 1
)
SELECT
    -- Assign a stable group ID so later tables can refer to each duplicate
    -- cluster without repeating the full composite key.
    ROW_NUMBER() OVER (
        ORDER BY
            patient_id,
            encounter_id,
            start_date
    ) AS duplicate_group_id,
    patient_id,
    encounter_id,
    start_date,
    duplicate_group_row_count
FROM grouped;

CHECKPOINT;

-- ------------------------------------------------------------
-- Type 2:
-- Same patient_id + start_date, but multiple encounter IDs.
-- ------------------------------------------------------------

-- Group by patient and encounter date, then keep only the groups where more
-- than one distinct encounter_id was observed on that date.
CREATE OR REPLACE TABLE dupcheck.type_2_duplicate_groups AS
WITH grouped AS (
    SELECT
        patient_id,
        start_date,
        COUNT(*) AS duplicate_group_row_count,
        COUNT(DISTINCT encounter_id) AS duplicate_group_distinct_encounter_id_count
    FROM dupcheck.encounter
    GROUP BY
        patient_id,
        start_date
    HAVING COUNT(DISTINCT encounter_id) > 1
)
SELECT
    ROW_NUMBER() OVER (
        ORDER BY
            patient_id,
            start_date
    ) AS duplicate_group_id,
    patient_id,
    start_date,
    duplicate_group_row_count,
    duplicate_group_distinct_encounter_id_count
FROM grouped;

CHECKPOINT;

-- Reduce the Type 2 duplicates to one row per distinct encounter so
-- downstream domain joins do not overcount repeated encounter rows.
CREATE OR REPLACE TABLE dupcheck.type_2_unique_duplicate_encounters AS
SELECT
    g.duplicate_group_id,
    g.patient_id,
    e.encounter_id,
    g.start_date
FROM dupcheck.encounter AS e
INNER JOIN dupcheck.type_2_duplicate_groups AS g
    ON e.patient_id = g.patient_id
   AND e.start_date = g.start_date
GROUP BY
    g.duplicate_group_id,
    g.patient_id,
    e.encounter_id,
    g.start_date;

CHECKPOINT;

-- Sparse count views emit rows only for Type 2 encounter dates having raw
-- rows in the corresponding domain. Joins deliberately remain encounter-only.
CREATE OR REPLACE VIEW dupcheck.type_2_lab_counts AS
SELECT t2.duplicate_group_id, t2.patient_id, t2.encounter_id, t2.start_date,
       COUNT(*)::BIGINT AS total_count,
       COUNT(*) FILTER (WHERE d.date = t2.start_date)::BIGINT AS date_matched_row_count,
       true AS lab_result_has_rows
FROM dupcheck.lab_result AS d
INNER JOIN dupcheck.type_2_unique_duplicate_encounters AS t2 ON d.encounter_id = t2.encounter_id
GROUP BY t2.duplicate_group_id, t2.patient_id, t2.encounter_id, t2.start_date;

CREATE OR REPLACE VIEW dupcheck.type_2_vitals_counts AS
SELECT t2.duplicate_group_id, t2.patient_id, t2.encounter_id, t2.start_date,
       COUNT(*)::BIGINT AS total_count,
       COUNT(*) FILTER (WHERE d.date = t2.start_date)::BIGINT AS date_matched_row_count,
       true AS vitals_has_rows
FROM dupcheck.vitals_signs AS d
INNER JOIN dupcheck.type_2_unique_duplicate_encounters AS t2 ON d.encounter_id = t2.encounter_id
GROUP BY t2.duplicate_group_id, t2.patient_id, t2.encounter_id, t2.start_date;

CREATE OR REPLACE VIEW dupcheck.type_2_diagnosis_counts AS
SELECT t2.duplicate_group_id, t2.patient_id, t2.encounter_id, t2.start_date,
       COUNT(*)::BIGINT AS total_count,
       COUNT(*) FILTER (WHERE d.date = t2.start_date)::BIGINT AS date_matched_row_count,
       true AS diagnosis_has_rows
FROM dupcheck.diagnosis AS d
INNER JOIN dupcheck.type_2_unique_duplicate_encounters AS t2 ON d.encounter_id = t2.encounter_id
GROUP BY t2.duplicate_group_id, t2.patient_id, t2.encounter_id, t2.start_date;

CREATE OR REPLACE VIEW dupcheck.type_2_procedure_counts AS
SELECT t2.duplicate_group_id, t2.patient_id, t2.encounter_id, t2.start_date,
       COUNT(*)::BIGINT AS total_count,
       COUNT(*) FILTER (WHERE d.date = t2.start_date)::BIGINT AS date_matched_row_count,
       true AS procedure_has_rows
FROM dupcheck.procedure AS d
INNER JOIN dupcheck.type_2_unique_duplicate_encounters AS t2 ON d.encounter_id = t2.encounter_id
GROUP BY t2.duplicate_group_id, t2.patient_id, t2.encounter_id, t2.start_date;

CREATE OR REPLACE VIEW dupcheck.type_2_medication_counts AS
WITH type_2_encounters AS (
    SELECT DISTINCT encounter_id FROM dupcheck.type_2_unique_duplicate_encounters
), medication_events AS (
    SELECT
        md.patient_id,
        md.encounter_id,
        md.unique_id,
        md.start_date AS event_date
    FROM dupcheck.medication_drug AS md
    INNER JOIN type_2_encounters AS t2
        ON md.encounter_id = t2.encounter_id
    WHERE md.unique_id IS NOT NULL

    UNION

    SELECT
        mi.patient_id,
        mi.encounter_id,
        mi.unique_id,
        mi.start_date AS event_date
    FROM dupcheck.medication_ingredient AS mi
    INNER JOIN type_2_encounters AS t2
        ON mi.encounter_id = t2.encounter_id
    WHERE mi.unique_id IS NOT NULL
),
unique_counts AS (
    SELECT
        t2.duplicate_group_id,
        t2.patient_id,
        t2.encounter_id,
        t2.start_date,
        COUNT(*)::BIGINT AS total_count,
        COUNT(*) FILTER (WHERE me.event_date = t2.start_date)::BIGINT AS date_matched_row_count
    FROM dupcheck.type_2_unique_duplicate_encounters AS t2
    INNER JOIN medication_events AS me
        ON t2.encounter_id = me.encounter_id
    GROUP BY
        t2.duplicate_group_id,
        t2.patient_id,
        t2.encounter_id,
        t2.start_date
),
drug_rows AS (
    SELECT
        t2.duplicate_group_id,
        t2.patient_id,
        t2.encounter_id,
        t2.start_date,
        true AS medication_drug_has_rows
    FROM dupcheck.type_2_unique_duplicate_encounters AS t2
    INNER JOIN dupcheck.medication_drug AS md
        ON t2.encounter_id = md.encounter_id
    GROUP BY
        t2.duplicate_group_id,
        t2.patient_id,
        t2.encounter_id,
        t2.start_date
),
ingredient_rows AS (
    SELECT
        t2.duplicate_group_id,
        t2.patient_id,
        t2.encounter_id,
        t2.start_date,
        true AS medication_ingredient_has_rows
    FROM dupcheck.type_2_unique_duplicate_encounters AS t2
    INNER JOIN dupcheck.medication_ingredient AS mi
        ON t2.encounter_id = mi.encounter_id
    GROUP BY
        t2.duplicate_group_id,
        t2.patient_id,
        t2.encounter_id,
        t2.start_date
), medication_count_keys AS (
    SELECT duplicate_group_id, patient_id, encounter_id, start_date FROM unique_counts
    UNION
    SELECT duplicate_group_id, patient_id, encounter_id, start_date FROM drug_rows
    UNION
    SELECT duplicate_group_id, patient_id, encounter_id, start_date FROM ingredient_rows
)
SELECT k.duplicate_group_id, k.patient_id, k.encounter_id, k.start_date,
       COALESCE(u.total_count, 0)::BIGINT AS total_count,
       COALESCE(u.date_matched_row_count, 0)::BIGINT AS date_matched_row_count,
       COALESCE(d.medication_drug_has_rows, false) AS medication_drug_has_rows,
       COALESCE(i.medication_ingredient_has_rows, false) AS medication_ingredient_has_rows
FROM medication_count_keys AS k
LEFT JOIN unique_counts AS u USING (duplicate_group_id, patient_id, encounter_id, start_date)
LEFT JOIN drug_rows AS d USING (duplicate_group_id, patient_id, encounter_id, start_date)
LEFT JOIN ingredient_rows AS i USING (duplicate_group_id, patient_id, encounter_id, start_date);

CHECKPOINT;

-- ------------------------------------------------------------
-- Type 3:
-- Same encounter_id linked to multiple different patient_id values.
-- ------------------------------------------------------------

-- Group by encounter_id and keep only those IDs that point to more than one
-- distinct patient.
CREATE OR REPLACE TABLE dupcheck.type_3_duplicate_groups AS
WITH grouped AS (
    SELECT
        encounter_id,
        COUNT(*) AS duplicate_group_row_count,
        COUNT(DISTINCT patient_id) AS duplicate_group_distinct_patient_id_count
    FROM dupcheck.encounter
    GROUP BY encounter_id
    HAVING COUNT(DISTINCT patient_id) > 1
)
SELECT
    ROW_NUMBER() OVER (
        ORDER BY encounter_id
    ) AS duplicate_group_id,
    encounter_id,
    duplicate_group_row_count,
    duplicate_group_distinct_patient_id_count
FROM grouped;

CHECKPOINT;

-- ------------------------------------------------------------
-- Summary statistics:
-- High-level summary across all duplicate definitions.
-- ------------------------------------------------------------

-- Stack the retained duplicate rules into one common shape so DuckDB prints
-- the summary as a compact box/table in the wrapper log.
CREATE OR REPLACE TABLE dupcheck.summary_statistics AS
WITH total_encounter_count AS (
    SELECT COUNT(*)::BIGINT AS total_encounters
    FROM dupcheck.encounter
),
summary_base AS (
    SELECT
        1 AS duplicate_rule_order,
        'Type 1: patient_id + encounter_id + start_date duplicates'::VARCHAR AS duplicate_definition,
        COUNT(*) AS duplicate_group_count,
        SUM(duplicate_group_row_count) AS duplicate_row_count
    FROM dupcheck.type_1_duplicate_groups

    UNION ALL

    SELECT
        2 AS duplicate_rule_order,
        'Type 2: patient_id + start_date duplicates with different encounter_id'::VARCHAR AS duplicate_definition,
        COUNT(*) AS duplicate_group_count,
        SUM(duplicate_group_row_count) AS duplicate_row_count
    FROM dupcheck.type_2_duplicate_groups

    UNION ALL

    SELECT
        3 AS duplicate_rule_order,
        'Type 3: encounter_id duplicates with different patient_id'::VARCHAR AS duplicate_definition,
        COUNT(*) AS duplicate_group_count,
        SUM(duplicate_group_row_count) AS duplicate_row_count
    FROM dupcheck.type_3_duplicate_groups
)
SELECT
    duplicate_definition,
    COALESCE(duplicate_group_count, 0) AS duplicate_group_count,
    COALESCE(duplicate_row_count, 0) AS duplicate_row_count,
    m.total_encounters,
    ROUND(
        COALESCE(duplicate_row_count, 0)::DOUBLE
        * 100.0
        / m.total_encounters::DOUBLE,
        6
    ) AS duplicate_row_pct_of_total_encounters
FROM summary_base
CROSS JOIN total_encounter_count AS m
ORDER BY duplicate_rule_order;

CHECKPOINT;

-- Emit the summary as the final result set so the wrapper log captures it in
-- DuckDB's box/table format.
SELECT *
FROM dupcheck.summary_statistics;
