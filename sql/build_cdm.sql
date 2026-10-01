-- ============================================================
-- build_cdm.sql
-- TriNetX -> OMOP CDM + Oncology Extension
-- Production build: global reusable maps, batch parquet outputs, chunked finalize
-- Standalone, parameterized DuckDB ETL
-- ============================================================
--
-- PURPOSE
-- This script converts the formatted and deduplicated TriNetX dataset into
-- OMOP CDM tables plus the OMOP oncology extension tables used in this build.
-- It is designed to be a single reproducible SQL program that can be run by
-- the wrapper shell script without depending on interactive session state.
--
-- INPUTS
-- 1. Deduplicated core TriNetX tables stored inside the DuckDB source
--    database configured by src_db
-- 2. Oncology and genomic source tables stored as parquet files in the
--    directory configured by tnx_dir
-- 3. Athena OMOP vocabulary CSV files stored in the configured vocabulary
--    directory
--
-- OUTPUTS
-- 1. Final OMOP tables in schema cdm
-- 2. Intermediate working tables in schemas stage and map
-- 3. One final summary table in schema meta, exported by the wrapper to CSV
--
-- SCHEMA ROLES
-- src   = source-aligned tables and views kept close to the formatted source
-- vocab = Athena vocabulary tables used for concept mapping
-- stage = normalized intermediate tables used to break the ETL into steps
-- map   = reusable concept-mapping tables
-- cdm   = final OMOP target tables
-- meta  = final summary plus temporary compact counts used to build it
--
-- HIGH-LEVEL FLOW
-- Step 1  = define runtime behavior, helper macros, and source layer objects
-- Step 2  = load the OMOP vocabulary into DuckDB
-- Step 3  = build person and visit_occurrence foundations once globally
-- Step 4  = build a stable patient_batch_map once globally
-- Step 5  = partition the largest patient-linked source domains once onto
--           NVMe-backed scratch storage by batch_id
-- Step 6  = normalize one patient batch of already-partitioned event tables
--           and attach each row to one visit
-- Step 7  = reuse global concept-mapping lookup tables
-- Step 8  = build batch-local feeder tables, then write one batch file per
--           target domain onto NVMe-backed scratch
-- Step 9  = after all batches finish, finalize each target domain from those
--           batch files, using chunked numbering where the domain is too large
-- Step 10 = compute source/emitted/standard-mapped summary statistics
--
-- Comments that mention patient, visit, or clinical domain mapping steps refer
-- to the core OMOP algorithm. Comments that mention partitioning, batch output,
-- merge, or finalize phases refer to this production execution flow.
--
-- PERFORMANCE / OOM DESIGN NOTES
-- This dataset is very large, so the wrapper renders this template into
-- separate prep, partition/map-build, patient-hash batch, batch-meta merge,
-- and chunked finalize SQL files. The logical ETL stays the same, but the
-- heavy event sources are materialized once into batch-tagged scratch storage
-- on NVMe so each batch stops rescanning the original source views.

-- Runtime tuning: keep concurrency conservative to reduce peak memory usage
-- while still allowing parallel execution where DuckDB can benefit from it.
PRAGMA threads = 6;

-- Runtime tuning: cap in-process memory so oversized joins spill to disk
-- instead of forcing the host into an out-of-memory condition.
PRAGMA memory_limit = '480GB';

-- Runtime tuning: direct temporary spill files to fast NVMe scratch space.
PRAGMA temp_directory = '__TEMP_DIR__';
SET max_temp_directory_size = '__MAX_TEMP_SIZE__';

-- Runtime tuning: allow DuckDB to reorder inserts internally for better
-- execution efficiency because this ETL does not depend on insertion order.
SET preserve_insertion_order = false;

-- Step 1: define the main source directory that holds the formatted TriNetX
-- parquet files. Later source views and tables read from this variable.
SET VARIABLE tnx_dir = '__TNX_DIR__';

-- Step 1: define the deduplicated DuckDB source database that contains the
-- large core clinical event tables after TriNetX cleanup and reassignment.
SET VARIABLE src_db = '__SRC_DB__';

-- Step 1: define the NVMe-backed scratch DuckDB file that stores one-time
-- batch-tagged source slices outside the final OMOP database.
SET VARIABLE partition_db = '__PARTITION_DB__';

-- Step 1: define the NVMe-backed directory that stores per-batch domain
-- outputs as parquet files. This replaces the previous design that appended
-- every batch into one ever-growing work-database table.
SET VARIABLE batch_output_dir = '__BATCH_OUTPUT_DIR__';

-- Step 9 parallel finalize control: numbered final-domain chunk files are
-- written here before a serial final assembly reads them into the work DB.
SET VARIABLE finalize_output_dir = '__FINALIZE_OUTPUT_DIR__';

-- Per-batch isolated workers export compact batch meta summaries here; the
-- wrapper merges them into the main work DB before finalize.
SET VARIABLE batch_meta_output_dir = '__BATCH_META_OUTPUT_DIR__';

-- Step 1: define the directory that contains the Athena vocabulary CSV files
-- used to translate source codes into OMOP standard concepts.
SET VARIABLE vocab_dir = '__VOCAB_DIR__';

-- Step 1 batch control: the wrapper sets the stable patient-hash modulus used
-- to decide which patients belong to the current batch. In non-batched runs
-- the value remains 1 so every patient is included.
SET VARIABLE batch_modulus = 64;

-- Step 1 batch control: the wrapper sets the current hash remainder to select
-- exactly one deterministic patient slice per batch pass.
SET VARIABLE batch_remainder = 0;

-- Step 1 batch control: the wrapper records the logical batch number here so
-- summary tables can retain one compact row of runtime-relevant counts per
-- batch instead of storing row-level detail tables.
SET VARIABLE batch_id = 0;

-- Finalize control: the wrapper can tune these chunk sizes independently of
-- the mapping logic so very large final domains can be numbered in bounded
-- slices without changing the OMOP semantics of the build.
SET VARIABLE condition_person_chunk_size = 500000;
SET VARIABLE procedure_person_chunk_size = 500000;
SET VARIABLE measurement_person_chunk_size = 500000;
SET VARIABLE drug_person_chunk_size = 500000;
SET VARIABLE observation_person_chunk_size = 500000;

-- Finalize control: the wrapper sets these only during chunked finalize
-- sub-phases. They tell the SQL which logical chunk is being materialized in
-- the current DuckDB invocation.
SET VARIABLE resume_source_table = '';
SET VARIABLE resume_chunk_id = 0;
SET VARIABLE rule_04_enabled = false;
SET VARIABLE rule_06_enabled = false;
SET VARIABLE rule_07_enabled = true;
SET VARIABLE rule_08_enabled = true;
SET VARIABLE rule_09_enabled = true;
SET VARIABLE rule_10_enabled = false;
SET VARIABLE rule_11_enabled = false;
SET VARIABLE rule_12_enabled = true;

-- Step 1: attach the deduplicated source database as a read-only database so
-- the ETL can query source tables without mutating the upstream source layer.
ATTACH '__SRC_DB__' AS srcdb (READ_ONLY);

-- Step 1: attach the scratch database used to hold the one-time partitioned
-- source slices. The wrapper rewrites this path per run.
ATTACH '__PARTITION_DB__' AS partitiondb;

-- Step 1: create the source-aligned schema that exposes one object per input
-- table so downstream SQL can read from a single, consistent namespace.
CREATE SCHEMA IF NOT EXISTS src;

-- Step 1: create the schema that stores OMOP Athena vocabulary tables.
CREATE SCHEMA IF NOT EXISTS vocab;

-- Step 1: create the schema that holds normalized staging tables used to
-- break the ETL into understandable intermediate steps.
CREATE SCHEMA IF NOT EXISTS stage;

-- Step 1: create the schema that holds concept maps and other reusable
-- lookups built from the vocabulary.
CREATE SCHEMA IF NOT EXISTS map;

-- Step 1: create the final OMOP target schema.
CREATE SCHEMA IF NOT EXISTS cdm;

-- Step 1: create the metadata schema for compact run metadata and final
-- summary statistics.
CREATE SCHEMA IF NOT EXISTS meta;

-- Heartbeat / status message for the wrapper logs. This marks the beginning
-- of the helper-macro and source-layer phase of the algorithm.
SELECT 'Step 1: create helper macros and source layer' AS status_message;

-- Date helper: parse full TriNetX YYYYMMDD date strings into SQL DATE values.
CREATE OR REPLACE MACRO tnx_date(x) AS (
  CASE
    WHEN x IS NULL THEN NULL
    WHEN length(trim(CAST(x AS VARCHAR))) = 8
      THEN CAST(STRPTIME(trim(CAST(x AS VARCHAR)), '%Y%m%d') AS DATE)
    ELSE NULL
  END
);

-- Date helper: parse TriNetX datetime strings into SQL TIMESTAMP values
-- when the source supplies a full YYYYMMDDHHMMSS value.
CREATE OR REPLACE MACRO tnx_datetime(x) AS (
  CASE
    WHEN x IS NULL THEN NULL
    WHEN length(trim(CAST(x AS VARCHAR))) = 14
      THEN CAST(STRPTIME(trim(CAST(x AS VARCHAR)), '%Y%m%d%H%M%S') AS TIMESTAMP)
    ELSE NULL
  END
);

-- Death-date helper: convert a privacy-rounded YYYYMM death value into the last
-- calendar day of that month, which is how this build derives OMOP death_date.
CREATE OR REPLACE MACRO month_end_date(x) AS (
  CASE
    WHEN x IS NULL THEN NULL
    WHEN length(trim(CAST(x AS VARCHAR))) = 6
      THEN last_day(CAST(STRPTIME(trim(CAST(x AS VARCHAR)) || '01', '%Y%m%d') AS DATE))
    ELSE NULL
  END
);

-- Flag helper: normalize yes/no/unknown-style flag fields so later logic
-- can compare one consistent representation instead of many source spellings.
CREATE OR REPLACE MACRO ynu_flag(x) AS (
  CASE upper(trim(COALESCE(CAST(x AS VARCHAR), '')))
    WHEN 'T' THEN 'T'
    WHEN 'TRUE' THEN 'T'
    WHEN '1' THEN 'T'
    WHEN 'F' THEN 'F'
    WHEN 'FALSE' THEN 'F'
    WHEN '0' THEN 'F'
    WHEN 'U' THEN 'U'
    WHEN 'UNKNOWN' THEN 'U'
    ELSE NULL
  END
);

CREATE OR REPLACE MACRO clinical_source_allowed(derived_value, source_value) AS (
  (getvariable('rule_07_enabled') OR ynu_flag(derived_value) IS DISTINCT FROM 'T')
  AND (getvariable('rule_08_enabled') OR upper(trim(COALESCE(CAST(source_value AS VARCHAR), '')))
       NOT IN ('NLP', 'EHR-NLP', 'HCO-NLP'))
);

CREATE OR REPLACE MACRO measurement_allowed(concept_id, numeric_value, result_concept_id, result_text, unit_id) AS (
  (NOT getvariable('rule_04_enabled') OR COALESCE(concept_id, 0) <> 0)
  AND (NOT getvariable('rule_10_enabled') OR numeric_value IS NULL OR COALESCE(unit_id, 0) <> 0)
  AND (NOT getvariable('rule_11_enabled') OR numeric_value IS NOT NULL
       OR NULLIF(trim(CAST(result_text AS VARCHAR)), '') IS NULL OR COALESCE(result_concept_id, 0) <> 0)
  AND (getvariable('rule_12_enabled') OR numeric_value IS NOT NULL
       OR COALESCE(result_concept_id, 0) <> 0 OR NULLIF(trim(CAST(result_text AS VARCHAR)), '') IS NOT NULL)
);

-- Provenance is computed during existing staging scans. Only the INTEGER is
-- carried forward: no per-event vocabulary join, extra scan, or raw strings.
-- Explicit derivation takes priority. TRINETX alone does not establish lineage.
CREATE OR REPLACE MACRO tnx_provenance_type(source_value, derived_value) AS (
  CASE
    WHEN ynu_flag(derived_value) = 'T' THEN
      CASE WHEN upper(trim(COALESCE(CAST(source_value AS VARCHAR), '')))
                     IN ('EHR', 'HCO', 'EHR-NLP', 'HCO-NLP')
        THEN 32882 ELSE 32880 END -- algorithm from EHR / algorithm, lineage unknown
    WHEN upper(trim(COALESCE(CAST(source_value AS VARCHAR), ''))) IN ('EHR', 'HCO')
      THEN 32817 -- EHR; do not infer orders, prescriptions, or administrations
    WHEN upper(trim(COALESCE(CAST(source_value AS VARCHAR), '')))
           IN ('EHR-NLP', 'HCO-NLP', 'NLP') THEN 32858
    WHEN upper(trim(COALESCE(CAST(source_value AS VARCHAR), '')))
           IN ('DEATH REGISTRY', 'REGISTRY', 'TUMOR REGISTRY', 'CANCER REGISTRY') THEN 32879
    ELSE 0 -- preserve the event when provenance is not established
  END::INTEGER
);

-- A derived end date alone does not make an encounter wholly synthetic.
-- Source TRINETX plus explicit non-derived start/derived end flags retains
-- encounter-record provenance; other derived records follow the generic rule.
CREATE OR REPLACE MACRO tnx_visit_provenance_type(source_value, derived_value, start_derived, end_derived) AS (
  CASE
    WHEN upper(trim(COALESCE(CAST(source_value AS VARCHAR), ''))) IN ('EHR', 'HCO', 'TRINETX')
         AND ynu_flag(derived_value) = 'T'
         AND ynu_flag(start_derived) = 'F' AND ynu_flag(end_derived) = 'T'
      THEN 32827
    WHEN tnx_provenance_type(source_value, derived_value) = 32817 THEN 32827
    ELSE tnx_provenance_type(source_value, derived_value)
  END::INTEGER
);

-- Vocabulary helper: normalize TriNetX code-system labels into OMOP vocabulary_id
-- values. This is the bridge between source code-system names and Athena's
-- vocabulary naming conventions.
CREATE OR REPLACE MACRO map_vocab_id(cs) AS (
  CASE upper(trim(COALESCE(CAST(cs AS VARCHAR), '')))
    WHEN 'ICD10CM' THEN 'ICD10CM'
    WHEN 'ICD-10-CM' THEN 'ICD10CM'
    WHEN 'ICD10' THEN 'ICD10CM'
    WHEN 'ICD9CM' THEN 'ICD9CM'
    WHEN 'ICD9' THEN 'ICD9CM'
    WHEN 'ICD10PCS' THEN 'ICD10PCS'
    WHEN 'ICD-10-PCS' THEN 'ICD10PCS'
    WHEN 'ICD9PROC' THEN 'ICD9Proc'
    WHEN 'ICD-9-PROC' THEN 'ICD9Proc'
    WHEN 'ICD-9-CM' THEN 'ICD9CM'
    WHEN 'CPT' THEN 'CPT4'
    WHEN 'CPT4' THEN 'CPT4'
    WHEN 'HCPCS' THEN 'HCPCS'
    WHEN 'LOINC' THEN 'LOINC'
    WHEN 'RXNORM' THEN 'RxNorm'
    WHEN 'NDC' THEN 'NDC'
    WHEN 'SNOMED' THEN 'SNOMED'
    WHEN 'HGVS' THEN 'HGVS'
    WHEN 'ICD-O' THEN 'ICDO3'
    WHEN 'TNX' THEN 'TNX'
    WHEN 'TRINETX - TUMOR PROPERTY' THEN 'TNX'
    WHEN 'TRINETX – TUMOR PROPERTY' THEN 'TNX'
    WHEN 'TRINETX - ONCOLOGY TREATMENT' THEN 'TNX'
    WHEN 'TRINETX – ONCOLOGY TREATMENT' THEN 'TNX'
    WHEN 'TRINETX - ONCOLOGY STAGE' THEN 'TNX'
    WHEN 'TRINETX – ONCOLOGY STAGE' THEN 'TNX'
    ELSE NULL
  END
);

-- Preserve both source code system and source code inside standard OMOP
-- *_source_value columns; no non-CDM columns are added to final tables.
CREATE OR REPLACE MACRO source_code_value(cs, code) AS (
  CASE
    WHEN code IS NULL THEN NULL
    WHEN trim(COALESCE(CAST(cs AS VARCHAR), '')) = ''
      THEN trim(CAST(code AS VARCHAR))
    ELSE trim(CAST(cs AS VARCHAR)) || ':' || trim(CAST(code AS VARCHAR))
  END
);

-- >>> COMMON END

-- Step 3 source layer: expose the formatted patient table directly from
-- parquet because patient is already unique and does not depend on the
-- deduplication database tables.
CREATE OR REPLACE VIEW src.patient AS
SELECT *
FROM read_parquet(getvariable('tnx_dir') || '/patient.parquet');

-- Step 3 source layer: expose the deduplicated encounter table that defines
-- the visit grain used throughout the rest of the ETL.
CREATE OR REPLACE VIEW src.encounter AS
SELECT *
FROM srcdb.dedup.encounter_dedup
WHERE clinical_source_allowed(derived_by_TriNetX, source_id);

-- Step 3 source layer: expose the deduplicated diagnosis events after the
-- encounter reassignment logic from the upstream deduplication process.
CREATE OR REPLACE VIEW src.diagnosis AS
SELECT *
FROM srcdb.dedup.diagnosis_dedup
WHERE clinical_source_allowed(derived_by_TriNetX, source_id);

-- Step 3 source layer: expose the deduplicated procedure events.
CREATE OR REPLACE VIEW src.procedure AS
SELECT *
FROM srcdb.dedup.procedure_dedup
WHERE clinical_source_allowed(derived_by_TriNetX, source_id);

-- Step 3 source layer: expose the deduplicated medication events.
CREATE OR REPLACE VIEW src.medication_drug AS
SELECT *
FROM srcdb.dedup.medication_drug_dedup
WHERE clinical_source_allowed(derived_by_TriNetX, source_id);

-- Step 3 source layer: expose deduplicated ingredient-level medication events.
-- Downstream partitioning keeps only unique_ids absent from medication_drug, so
-- product-level drug rows remain primary and ingredient rows add only otherwise
-- missing medication events.
CREATE OR REPLACE VIEW src.medication_ingredient AS
SELECT *
FROM srcdb.dedup.medication_ingredient_dedup
WHERE clinical_source_allowed(derived_by_TriNetX, source_id);

-- Step 3 source layer: expose the deduplicated laboratory result events.
CREATE OR REPLACE VIEW src.lab_result AS
SELECT *
FROM srcdb.dedup.lab_result_dedup
WHERE clinical_source_allowed(derived_by_TriNetX, source_id);

-- Step 3 source layer: expose the deduplicated vital-sign events.
CREATE OR REPLACE VIEW src.vitals_signs AS
SELECT *
FROM srcdb.dedup.vitals_dedup
WHERE clinical_source_allowed(derived_by_TriNetX, source_id);

-- Step 3 source layer: materialize the oncology tumor parquet file into the
-- build database so later joins do not repeatedly rescan the parquet source.
CREATE OR REPLACE TABLE src.tumor AS
SELECT *
FROM read_parquet(getvariable('tnx_dir') || '/tumor.parquet')
WHERE clinical_source_allowed(derived_by_TriNetX, source_id);

-- Step 3 source layer: materialize tumor property rows that add staging and
-- other cancer-specific modifiers not present in core event tables.
CREATE OR REPLACE TABLE src.tumor_properties AS
SELECT *
FROM read_parquet(getvariable('tnx_dir') || '/tumor_properties.parquet')
WHERE clinical_source_allowed(derived_by_TriNetX, source_id);

-- Step 3 source layer: materialize oncology treatment events that may later
-- route into procedure, drug, or observation depending on vocabulary mapping.
CREATE OR REPLACE TABLE src.oncology_treatment AS
SELECT *
FROM read_parquet(getvariable('tnx_dir') || '/oncology_treatment.parquet')
WHERE clinical_source_allowed(derived_by_TriNetX, source_id);

-- Step 3 source layer: materialize genomic findings for later routing to
-- measurement or observation.
CREATE OR REPLACE TABLE src.genomic AS
SELECT *
FROM read_parquet(getvariable('tnx_dir') || '/genomic.parquet')
WHERE clinical_source_allowed(derived_by_TriNetX, source_id);

-- Step 3 source layer: materialize chemotherapy line abstractions used to
-- create treatment episodes in the oncology extension.
CREATE OR REPLACE TABLE src.chemo_lines AS
SELECT *
FROM read_parquet(getvariable('tnx_dir') || '/chemo_lines.parquet')
WHERE clinical_source_allowed(derived_by_TriNetX, source_id);

-- >>> PREP START

-- Heartbeat / status message for the vocabulary-loading phase.
SELECT 'Step 2: load Athena vocabulary' AS status_message;

-- Step 2: load the main CONCEPT table and the CPT4 add-on concept file into
-- one DuckDB table so later maps can use a single vocabulary source.
CREATE OR REPLACE TABLE vocab.concept AS
SELECT *
FROM read_csv_auto(getvariable('vocab_dir') || '/CONCEPT.csv', union_by_name = true)
UNION ALL
SELECT *
FROM read_csv_auto(getvariable('vocab_dir') || '/CONCEPT_CPT4.csv', union_by_name = true);

-- Step 2: load the relationship table used to follow "Maps to" and
-- "Concept replaced by" paths from source concepts to standard concepts.
CREATE OR REPLACE TABLE vocab.concept_relationship AS
SELECT *
FROM read_csv_auto(getvariable('vocab_dir') || '/CONCEPT_RELATIONSHIP.csv', union_by_name = true);

-- Persist the vocabulary load before moving into larger staging work so the
-- engine can release transient resources from the CSV import phase.
CHECKPOINT;

-- Heartbeat / status message for the person and visit foundation phase.
SELECT 'Step 3: build person and visit layers' AS status_message;

-- Prep: copy the patient source into a clean staging table that contains
-- the fields needed for cdm.person, death, and source-value preservation.
CREATE OR REPLACE TABLE stage.patient_universe AS
SELECT
  patient_id,
  sex,
  race,
  ethnicity,
  year_of_birth,
  month_year_death,
  tnx_provenance_type(death_date_source_id, FALSE) AS death_type_concept_id
FROM src.patient;

-- Step 5: assign one deterministic OMOP person_id to each unique patient_id.
-- This bridge becomes the main link from every later source table to cdm.person.
CREATE OR REPLACE TABLE stage.person_bridge AS
SELECT
  patient_id,
  ROW_NUMBER() OVER (ORDER BY patient_id) AS person_id
FROM stage.patient_universe;

-- Step 4: assign every patient to one stable batch_id once globally. The
-- partition phase and the batch loop both reuse this map so batch membership
-- is deterministic and consistent across all source domains.
CREATE OR REPLACE TABLE stage.patient_batch_map AS
SELECT
  patient_id,
  MOD(hash(patient_id), CAST(getvariable('batch_modulus') AS UBIGINT))::UBIGINT AS batch_id
FROM stage.person_bridge;

-- Person build: create the final cdm.person table. This is where patient-level
-- demographic values are translated into OMOP fields while raw source values
-- are retained in the *_source_value columns whenever possible.
CREATE OR REPLACE TABLE cdm.person AS
SELECT
  pb.person_id::BIGINT AS person_id,
  CASE upper(trim(COALESCE(pu.sex, '')))
    WHEN 'M' THEN 8507
    WHEN 'MALE' THEN 8507
    WHEN 'F' THEN 8532
    WHEN 'FEMALE' THEN 8532
    ELSE 0
  END::INTEGER AS gender_concept_id,
  TRY_CAST(pu.year_of_birth AS INTEGER) AS year_of_birth,
  NULL::INTEGER AS month_of_birth,
  NULL::INTEGER AS day_of_birth,
  NULL::TIMESTAMP AS birth_datetime,
  CASE trim(COALESCE(pu.race, ''))
    WHEN 'American Indian or Alaska Native' THEN 8657
    WHEN 'Asian' THEN 8515
    WHEN 'Black or African American' THEN 8516
    WHEN 'White' THEN 8527
    ELSE 0
  END::INTEGER AS race_concept_id,
  CASE trim(COALESCE(pu.ethnicity, ''))
    WHEN 'Hispanic or Latino' THEN 38003563
    WHEN 'Not Hispanic or Latino' THEN 38003564
    ELSE 0
  END::INTEGER AS ethnicity_concept_id,
  NULL::BIGINT AS location_id,
  NULL::BIGINT AS provider_id,
  NULL::BIGINT AS care_site_id,
  pu.patient_id::VARCHAR AS person_source_value,
  pu.sex::VARCHAR AS gender_source_value,
  NULL::INTEGER AS gender_source_concept_id,
  pu.race::VARCHAR AS race_source_value,
  NULL::INTEGER AS race_source_concept_id,
  pu.ethnicity::VARCHAR AS ethnicity_source_value,
  NULL::INTEGER AS ethnicity_source_concept_id
FROM stage.patient_universe pu
JOIN stage.person_bridge pb
  ON pu.patient_id = pb.patient_id;

-- Visit helper: define a human-readable lookup from TriNetX encounter type
-- abbreviations to the OMOP visit concept names we want to resolve.
CREATE OR REPLACE TABLE map.visit_concept_source AS
SELECT *
FROM (
  VALUES
    ('IMP', 'Inpatient Visit'),
    ('NONAC', 'Inpatient Visit'),
    ('EMER', 'Emergency Room Visit'),
    ('AMB', 'Outpatient Visit'),
    ('PRENC', 'Outpatient Visit'),
    ('HH', 'Home Visit'),
    ('OBSENC', 'Observation Room'),
    ('SS', 'Observation Room'),
    ('VR', 'Outpatient Visit')
) AS t(source_type, concept_name);

-- Visit helper: turn the encounter type lookup above into actual OMOP
-- concept_id values by matching the target visit concept names in vocabulary.
CREATE OR REPLACE TABLE map.visit_concept_map AS
SELECT
  s.source_type,
  MIN(c.concept_id) AS concept_id
FROM map.visit_concept_source s
LEFT JOIN vocab.concept c
  ON c.domain_id = 'Visit'
 AND c.standard_concept = 'S'
 AND c.invalid_reason IS NULL
 AND upper(c.concept_name) = upper(s.concept_name)
GROUP BY s.source_type;

-- Visit build: normalize encounter dates, datetimes, and provenance columns into a
-- single staging table at the visit grain defined by patient_id + encounter_id
-- + start_date.
CREATE OR REPLACE TABLE stage.encounter_universe AS
SELECT
  encounter_tmp_row_id,
  patient_id,
  encounter_id,
  tnx_date(start_date) AS visit_start_date,
  tnx_date(COALESCE(end_date, start_date)) AS visit_end_date,
  tnx_datetime(start_date) AS visit_start_datetime,
  tnx_datetime(end_date) AS visit_end_datetime,
  type AS encounter_type_source_value,
  tnx_visit_provenance_type(source_id, derived_by_TriNetX,
    start_date_derived_by_TriNetX, end_date_derived_by_TriNetX) AS visit_type_concept_id
FROM src.encounter;

-- Visit build: assign a deterministic visit_occurrence_id to every encounter row.
-- Later domain rows link by patient_id + encounter_id; event dates are used
-- only to choose among multiple visit rows for the same encounter key.
CREATE OR REPLACE TABLE stage.encounter_map AS
SELECT
  eu.encounter_tmp_row_id,
  pb.person_id,
  eu.patient_id,
  eu.encounter_id,
  eu.visit_start_date,
  COALESCE(eu.visit_end_date, eu.visit_start_date) AS visit_end_date,
  eu.visit_start_datetime,
  eu.visit_end_datetime,
  eu.encounter_type_source_value,
  eu.visit_type_concept_id,
  ROW_NUMBER() OVER (
    ORDER BY
      pb.person_id,
      eu.patient_id,
      eu.encounter_id,
      eu.visit_start_date,
      COALESCE(eu.visit_end_date, eu.visit_start_date),
      eu.encounter_tmp_row_id
  ) AS visit_occurrence_id
FROM stage.encounter_universe eu
JOIN stage.person_bridge pb
  ON eu.patient_id = pb.patient_id;

-- Visit build: create the final cdm.visit_occurrence table from the encounter bridge.
-- Raw encounter_id is preserved as visit_source_value and the mapped visit type
-- becomes visit_concept_id when a standard match is available.
CREATE OR REPLACE TABLE cdm.visit_occurrence AS
SELECT
  em.visit_occurrence_id::BIGINT AS visit_occurrence_id,
  em.person_id::BIGINT AS person_id,
  COALESCE(vcm.concept_id, 0)::INTEGER AS visit_concept_id,
  em.visit_start_date AS visit_start_date,
  em.visit_start_datetime AS visit_start_datetime,
  COALESCE(em.visit_end_date, em.visit_start_date) AS visit_end_date,
  em.visit_end_datetime AS visit_end_datetime,
  em.visit_type_concept_id AS visit_type_concept_id,
  NULL::BIGINT AS provider_id,
  NULL::BIGINT AS care_site_id,
  em.encounter_id::VARCHAR AS visit_source_value,
  NULL::INTEGER AS visit_source_concept_id,
  NULL::INTEGER AS admitted_from_concept_id,
  NULL::VARCHAR AS admitted_from_source_value,
  NULL::INTEGER AS discharged_to_concept_id,
  NULL::VARCHAR AS discharged_to_source_value,
  NULL::BIGINT AS preceding_visit_occurrence_id
FROM stage.encounter_map em
LEFT JOIN map.visit_concept_map vcm
  ON upper(trim(COALESCE(em.encounter_type_source_value, ''))) = vcm.source_type;

-- Summary prep: patient and encounter are built once globally
-- rather than batchwise, so their source and emitted counts are stored once
-- here and later combined with the accumulated batch counts from the heavy
-- event tables.
CREATE OR REPLACE TABLE meta.global_source_row_counts AS
SELECT 'patient' AS source_table, COUNT(*)::BIGINT AS total_source_rows FROM stage.patient_universe
UNION ALL
SELECT 'encounter' AS source_table, COUNT(*)::BIGINT AS total_source_rows FROM stage.encounter_universe;

-- Summary prep: because every patient row becomes one person row
-- and every encounter row becomes one visit row in the global prep pass, the
-- emitted counts for these two source tables equal their source counts.
CREATE OR REPLACE TABLE meta.global_emitted_row_counts AS
SELECT source_table, total_source_rows AS emitted_rows
FROM meta.global_source_row_counts;

-- Summary prep: patient and encounter rows are structural OMOP rows rather
-- than source-code events, so once emitted they count as standard mapped.
CREATE OR REPLACE TABLE meta.global_standard_mapped_row_counts AS
SELECT source_table, total_source_rows AS standard_mapped_rows
FROM meta.global_source_row_counts;

-- Summary prep: initialize the compact per-batch source-count
-- table. Each batch appends one row per source table it processed.
CREATE OR REPLACE TABLE meta.batch_source_row_counts (
  batch_id BIGINT,
  source_table VARCHAR,
  total_source_rows BIGINT
);

-- Summary prep: initialize the compact per-batch emitted-count
-- table. Each batch appends one row per source table describing how many source
-- events were emitted into a CDM or oncology extension table.
CREATE OR REPLACE TABLE meta.batch_emitted_row_counts (
  batch_id BIGINT,
  source_table VARCHAR,
  emitted_rows BIGINT
);

-- Summary prep: initialize the compact per-batch standard-concept count table.
-- This separates "row emitted" from "row emitted with a nonzero mapped concept".
CREATE OR REPLACE TABLE meta.batch_standard_mapped_row_counts (
  batch_id BIGINT,
  source_table VARCHAR,
  standard_mapped_rows BIGINT
);


-- >>> PARTITION START

-- Heartbeat / status message for the one-time source partitioning phase.
SELECT 'Step 5: materialize batch-tagged source partitions on NVMe' AS status_message;

-- Step 5: partition diagnosis rows once by joining them to the stable patient
-- batch map, then materialize the result into the attached scratch database.
CREATE OR REPLACE TABLE partitiondb.diagnosis_partitioned AS
SELECT
  pbm.batch_id,
  d.*
FROM src.diagnosis d
JOIN stage.patient_batch_map pbm
  ON d.patient_id = pbm.patient_id
ORDER BY pbm.batch_id, d.patient_id;

-- Step 5: partition procedure rows once onto NVMe-backed scratch.
CREATE OR REPLACE TABLE partitiondb.procedure_partitioned AS
SELECT
  pbm.batch_id,
  p.*
FROM src.procedure p
JOIN stage.patient_batch_map pbm
  ON p.patient_id = pbm.patient_id
ORDER BY pbm.batch_id, p.patient_id;

-- Step 5: partition laboratory result rows once onto NVMe-backed scratch.
CREATE OR REPLACE TABLE partitiondb.lab_result_partitioned AS
SELECT
  pbm.batch_id,
  l.*
FROM src.lab_result l
JOIN stage.patient_batch_map pbm
  ON l.patient_id = pbm.patient_id
ORDER BY pbm.batch_id, l.patient_id;

-- Step 5: partition vital-sign rows once onto NVMe-backed scratch.
CREATE OR REPLACE TABLE partitiondb.vitals_signs_partitioned AS
SELECT
  pbm.batch_id,
  v.*
FROM src.vitals_signs v
JOIN stage.patient_batch_map pbm
  ON v.patient_id = pbm.patient_id
ORDER BY pbm.batch_id, v.patient_id;

-- Step 5: partition medication rows once onto NVMe-backed scratch.
CREATE OR REPLACE TABLE partitiondb.medication_drug_partitioned AS
SELECT
  pbm.batch_id,
  m.*
FROM src.medication_drug m
JOIN stage.patient_batch_map pbm
  ON m.patient_id = pbm.patient_id
ORDER BY pbm.batch_id, m.patient_id;

-- Step 5: materialize the product/order-level medication unique_ids once so
-- ingredient rows can be anti-joined without repeatedly scanning medication_drug
-- in each patient batch.
CREATE OR REPLACE TABLE partitiondb.medication_drug_unique_ids AS
SELECT DISTINCT unique_id
FROM src.medication_drug
WHERE unique_id IS NOT NULL;

-- Step 5: partition ingredient-level medication rows only when their unique_id
-- is absent from medication_drug. This preserves ingredient-only medication
-- events while avoiding product+ingredient double-counting for shared events.
CREATE OR REPLACE TABLE partitiondb.medication_ingredient_partitioned AS
SELECT
  pbm.batch_id,
  mi.*
FROM src.medication_ingredient mi
JOIN stage.patient_batch_map pbm
  ON mi.patient_id = pbm.patient_id
ANTI JOIN partitiondb.medication_drug_unique_ids du
  ON mi.unique_id = du.unique_id
WHERE getvariable('rule_09_enabled')
ORDER BY pbm.batch_id, mi.patient_id;

-- Step 5: partition tumor rows once onto NVMe-backed scratch.
CREATE OR REPLACE TABLE partitiondb.tumor_partitioned AS
SELECT
  pbm.batch_id,
  t.*
FROM src.tumor t
JOIN stage.patient_batch_map pbm
  ON t.patient_id = pbm.patient_id
ORDER BY pbm.batch_id, t.patient_id;

-- Step 5: partition tumor property rows once onto NVMe-backed scratch.
CREATE OR REPLACE TABLE partitiondb.tumor_properties_partitioned AS
SELECT
  pbm.batch_id,
  tp.*
FROM src.tumor_properties tp
JOIN stage.patient_batch_map pbm
  ON tp.patient_id = pbm.patient_id
ORDER BY pbm.batch_id, tp.patient_id;

-- Step 5: partition oncology treatment rows once onto NVMe-backed scratch.
CREATE OR REPLACE TABLE partitiondb.oncology_treatment_partitioned AS
SELECT
  pbm.batch_id,
  ot.*
FROM src.oncology_treatment ot
JOIN stage.patient_batch_map pbm
  ON ot.patient_id = pbm.patient_id
ORDER BY pbm.batch_id, ot.patient_id;

-- Step 5: partition genomic rows once onto NVMe-backed scratch.
CREATE OR REPLACE TABLE partitiondb.genomic_partitioned AS
SELECT
  pbm.batch_id,
  g.*
FROM src.genomic g
JOIN stage.patient_batch_map pbm
  ON g.patient_id = pbm.patient_id
ORDER BY pbm.batch_id, g.patient_id;

-- Step 5: partition chemotherapy line rows once onto NVMe-backed scratch.
CREATE OR REPLACE TABLE partitiondb.chemo_lines_partitioned AS
SELECT
  pbm.batch_id,
  cl.*
FROM src.chemo_lines cl
JOIN stage.patient_batch_map pbm
  ON cl.patient_id = pbm.patient_id
ORDER BY pbm.batch_id, cl.patient_id;


-- Build reusable source-code concept maps once from the full batch-clustered
-- partition tables. Batch workers reuse these tables from their isolated work
-- DB snapshot instead of rebuilding vocabulary joins.
SELECT 'Step 5b: build global reusable concept maps' AS status_message;

CREATE OR REPLACE TABLE map.diagnosis_codes AS
SELECT DISTINCT map_vocab_id(code_system) AS vocabulary_id, code
FROM partitiondb.diagnosis_partitioned
WHERE map_vocab_id(code_system) IS NOT NULL
  AND code IS NOT NULL;

CREATE OR REPLACE TABLE map.procedure_codes AS
SELECT DISTINCT
  CASE
    WHEN upper(trim(COALESCE(code_system, ''))) IN ('ICD-9-CM', 'ICD9CM', 'ICD9')
      THEN 'ICD9Proc'
    ELSE map_vocab_id(code_system)
  END AS vocabulary_id,
  code
FROM partitiondb.procedure_partitioned
WHERE (
    CASE
      WHEN upper(trim(COALESCE(code_system, ''))) IN ('ICD-9-CM', 'ICD9CM', 'ICD9')
        THEN 'ICD9Proc'
      ELSE map_vocab_id(code_system)
    END
  ) IS NOT NULL
  AND code IS NOT NULL;

CREATE OR REPLACE TABLE map.lab_codes AS
SELECT DISTINCT map_vocab_id(code_system) AS vocabulary_id, code
FROM partitiondb.lab_result_partitioned
WHERE map_vocab_id(code_system) IS NOT NULL
  AND code IS NOT NULL;

CREATE OR REPLACE TABLE map.vitals_codes AS
SELECT DISTINCT map_vocab_id(code_system) AS vocabulary_id, code
FROM partitiondb.vitals_signs_partitioned
WHERE map_vocab_id(code_system) IS NOT NULL
  AND code IS NOT NULL;

-- Reusable unit lookup: match valid Standard UCUM codes directly and retain a
-- small set of unambiguous notation aliases used across TriNetX exports.
CREATE OR REPLACE TABLE map.measurement_unit_map AS
WITH standard_units AS (
  SELECT concept_code, concept_id
  FROM vocab.concept
  WHERE vocabulary_id = 'UCUM'
    AND domain_id = 'Unit'
    AND standard_concept = 'S'
    AND invalid_reason IS NULL
),
aliases(source_unit_value, target_concept_code) AS (
  VALUES
    ('mL/min/{1.73_m2}', 'mL/min/(173.10*-2.m2)'),
    ('U/L', '[U]/L'),
    ('[lb_av]', '[lb_us]'),
    ('{breaths}/min', '/min'),
    ('{beats}/min', '/min'),
    ('[pH]', 'pH'),
    ('{INR}', '{ratio}'),
    ('{Spec grav}', '{ratio}'),
    ('{score}', '[score]'),
    ('m[IU]/L', '10*-3.[iU]/L'),
    ('m[IU]/mL', '10*-3.[iU]/mL'),
    ('k[IU]/L', '10*3.[iU]/L'),
    ('u[IU]/mL', '10*-6.[iU]/mL'),
    ('[IU]/L', '[iU]/L'),
    ('[IU]/mL', '[iU]/mL'),
    ('/100{WBCs}', '/100.{WBC}'),
    ('{Ehrlich''U}/dL', '[EU]/dL'),
    ('{Ratio}', '{ratio}'),
    ('{Index_val}', '{index}'),
    ('{index_val}', '{index}'),
    ('g/l', 'g/L'),
    ('mL/m2', 'ml/m2'),
    ('nmol/ml', 'nmol/mL'),
    ('ug/(24.H)', 'ug/(24.h)'),
    ('U/U', '{ratio}'),
    ('{Log_copies}/mL', 'lg({copies})/mL'),
    ('{log_copies}/mL', 'lg({copies})/mL'),
    ('{Log_IU}/mL', 'lg([iU])/mL'),
    ('ug/mL{FEU}', 'ug{FEU}/mL')
),
candidates AS (
  SELECT concept_code AS source_unit_value, concept_id, 1 AS priority
  FROM standard_units
  UNION ALL
  SELECT a.source_unit_value, u.concept_id, 2 AS priority
  FROM aliases a
  JOIN standard_units u
    ON a.target_concept_code = u.concept_code
),
ranked AS (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY source_unit_value ORDER BY priority, concept_id
  ) AS rn
  FROM candidates
)
SELECT source_unit_value, concept_id AS unit_concept_id
FROM ranked
WHERE rn = 1;

CREATE OR REPLACE TABLE map.medication_codes AS
SELECT DISTINCT map_vocab_id(code_system) AS vocabulary_id, code
FROM partitiondb.medication_drug_partitioned
WHERE map_vocab_id(code_system) IS NOT NULL
  AND code IS NOT NULL
UNION
SELECT DISTINCT map_vocab_id(code_system) AS vocabulary_id, code
FROM partitiondb.medication_ingredient_partitioned
WHERE map_vocab_id(code_system) IS NOT NULL
  AND code IS NOT NULL;

CREATE OR REPLACE TABLE map.genomic_codes AS
SELECT DISTINCT map_vocab_id(code_system) AS vocabulary_id, code
FROM partitiondb.genomic_partitioned
WHERE map_vocab_id(code_system) IS NOT NULL
  AND code IS NOT NULL;

CREATE OR REPLACE TABLE map.oncology_treatment_codes AS
SELECT DISTINCT map_vocab_id(oncology_treatment_code_system) AS vocabulary_id, oncology_treatment_code AS code
FROM partitiondb.oncology_treatment_partitioned
WHERE map_vocab_id(oncology_treatment_code_system) IS NOT NULL
  AND oncology_treatment_code IS NOT NULL;

CREATE OR REPLACE TABLE map.tumor_condition_codes AS
SELECT DISTINCT map_vocab_id(morphology_code_system) AS vocabulary_id, morphology_code AS code, 1 AS priority
FROM partitiondb.tumor_partitioned
WHERE map_vocab_id(morphology_code_system) IS NOT NULL
  AND morphology_code IS NOT NULL
UNION ALL
SELECT DISTINCT map_vocab_id(tumor_site_code_system) AS vocabulary_id, tumor_site_code AS code, 2 AS priority
FROM partitiondb.tumor_partitioned
WHERE map_vocab_id(tumor_site_code_system) IS NOT NULL
  AND tumor_site_code IS NOT NULL;

-- Diagnosis mapping support: resolve each distinct diagnosis source code to its
-- source concept row in the OMOP vocabulary so later routing can distinguish
-- between "no source concept", "has source concept but no standard target",
-- and "maps to a supported or unsupported target domain".
CREATE OR REPLACE TABLE map.diagnosis_source_concepts AS
SELECT
  dc.vocabulary_id,
  dc.code,
  c.concept_id AS source_concept_id,
  c.domain_id AS source_domain_id,
  c.standard_concept AS source_standard_concept,
  c.invalid_reason AS source_invalid_reason
FROM map.diagnosis_codes dc
LEFT JOIN vocab.concept c
  ON c.vocabulary_id = dc.vocabulary_id
 AND c.concept_code = dc.code;

-- Diagnosis mapping support: retain every distinct "Maps to" target at the
-- winning relationship tier; identity and replacement paths remain singular.
CREATE OR REPLACE TABLE map.diagnosis_target_candidates AS
WITH candidates AS (
  SELECT
    vocabulary_id,
    code,
    source_concept_id,
    source_concept_id AS target_concept_id,
    source_domain_id AS target_domain_id,
    'identity' AS relationship_id,
    1 AS relationship_priority
  FROM map.diagnosis_source_concepts
  WHERE source_standard_concept = 'S'
    AND source_invalid_reason IS NULL
  UNION ALL
  SELECT
    sc.vocabulary_id,
    sc.code,
    sc.source_concept_id,
    c2.concept_id AS target_concept_id,
    c2.domain_id AS target_domain_id,
    cr.relationship_id,
    CASE cr.relationship_id
      WHEN 'Concept replaced by' THEN 2
      WHEN 'Maps to' THEN 3
      ELSE 9
    END
  FROM map.diagnosis_source_concepts sc
  JOIN vocab.concept_relationship cr
    ON sc.source_concept_id = cr.concept_id_1
   AND cr.invalid_reason IS NULL
   AND cr.relationship_id IN ('Concept replaced by', 'Maps to')
  JOIN vocab.concept c2
    ON c2.concept_id = cr.concept_id_2
   AND c2.standard_concept = 'S'
   AND c2.invalid_reason IS NULL
),
deduplicated AS (
  SELECT * EXCLUDE (target_rn)
  FROM (
    SELECT *, ROW_NUMBER() OVER (
      PARTITION BY vocabulary_id, code, target_concept_id
      ORDER BY relationship_priority, source_concept_id
    ) AS target_rn
    FROM candidates
  )
  WHERE target_rn = 1
),
ranked AS (
  SELECT *,
    MIN(relationship_priority) OVER (PARTITION BY vocabulary_id, code) AS best_priority,
    ROW_NUMBER() OVER (PARTITION BY vocabulary_id, code ORDER BY relationship_priority, target_concept_id) AS rn
  FROM deduplicated
)
SELECT vocabulary_id, code, source_concept_id, target_concept_id, target_domain_id
FROM ranked
WHERE relationship_priority = best_priority
  AND (relationship_priority = 3 OR rn = 1);

-- Diagnosis mapping table: keep only the diagnosis targets that the current ETL
-- can route directly into supported OMOP domains.
CREATE OR REPLACE TABLE map.diagnosis_any_map AS
SELECT *,
  ROW_NUMBER() OVER (PARTITION BY vocabulary_id, code ORDER BY target_concept_id) = 1 AS is_primary_target
FROM map.diagnosis_target_candidates
WHERE target_domain_id IN ('Condition', 'Observation', 'Procedure', 'Measurement');

-- Procedure mapping support: resolve each distinct procedure source code to its
-- source concept row in the OMOP vocabulary for clearer downstream routing and
-- route selection.
CREATE OR REPLACE TABLE map.procedure_source_concepts AS
SELECT
  pc.vocabulary_id,
  pc.code,
  c.concept_id AS source_concept_id,
  c.domain_id AS source_domain_id,
  c.standard_concept AS source_standard_concept,
  c.invalid_reason AS source_invalid_reason
FROM map.procedure_codes pc
LEFT JOIN vocab.concept c
  ON c.vocabulary_id = pc.vocabulary_id
 AND c.concept_code = pc.code;

-- Procedure mapping support: retain every distinct winning "Maps to" target;
-- replacement and CPT4 fallback relationships remain alternative paths.
CREATE OR REPLACE TABLE map.procedure_target_candidates AS
WITH candidates AS (
  SELECT
    vocabulary_id,
    code,
    source_concept_id,
    source_concept_id AS target_concept_id,
    source_domain_id AS target_domain_id,
    'identity' AS relationship_id,
    1 AS relationship_priority
  FROM map.procedure_source_concepts
  WHERE source_standard_concept = 'S'
    AND source_invalid_reason IS NULL
  UNION ALL
  SELECT
    sc.vocabulary_id,
    sc.code,
    sc.source_concept_id,
    c2.concept_id AS target_concept_id,
    c2.domain_id AS target_domain_id,
    cr.relationship_id,
    CASE cr.relationship_id
      WHEN 'Concept replaced by' THEN 2
      WHEN 'Maps to' THEN 3
      WHEN 'CPT4 - SNOMED eq' THEN 4
      WHEN 'CPT4 - SNOMED cat' THEN 5
      ELSE 9
    END
  FROM map.procedure_source_concepts sc
  JOIN vocab.concept_relationship cr
    ON sc.source_concept_id = cr.concept_id_1
   AND cr.invalid_reason IS NULL
   AND cr.relationship_id IN ('Concept replaced by', 'Maps to', 'CPT4 - SNOMED eq', 'CPT4 - SNOMED cat')
  JOIN vocab.concept c2
    ON c2.concept_id = cr.concept_id_2
   AND c2.standard_concept = 'S'
   AND c2.invalid_reason IS NULL
),
deduplicated AS (
  SELECT * EXCLUDE (target_rn)
  FROM (
    SELECT *, ROW_NUMBER() OVER (
      PARTITION BY vocabulary_id, code, target_concept_id
      ORDER BY relationship_priority, source_concept_id
    ) AS target_rn
    FROM candidates
  )
  WHERE target_rn = 1
),
ranked AS (
  SELECT *,
    MIN(relationship_priority) OVER (PARTITION BY vocabulary_id, code) AS best_priority,
    ROW_NUMBER() OVER (PARTITION BY vocabulary_id, code ORDER BY relationship_priority, target_concept_id) AS rn
  FROM deduplicated
)
SELECT vocabulary_id, code, source_concept_id, target_concept_id, target_domain_id
FROM ranked
WHERE relationship_priority = best_priority
  AND (relationship_priority = 3 OR rn = 1);

-- Procedure mapping table: keep only the procedure targets that the current ETL
-- can route directly into supported OMOP domains.
CREATE OR REPLACE TABLE map.procedure_any_map AS
SELECT *,
  ROW_NUMBER() OVER (PARTITION BY vocabulary_id, code ORDER BY target_concept_id) = 1 AS is_primary_target
FROM map.procedure_target_candidates
WHERE target_domain_id IN ('Condition', 'Procedure', 'Measurement', 'Observation', 'Drug', 'Device');

-- Resolve laboratory codes to their standard target domain.
CREATE OR REPLACE TABLE map.lab_result_target_candidates AS
WITH source_concepts AS (
  SELECT
    lc.vocabulary_id,
    lc.code,
    c.concept_id AS source_concept_id,
    c.domain_id AS source_domain_id,
    c.standard_concept AS source_standard_concept,
    c.invalid_reason AS source_invalid_reason
  FROM map.lab_codes lc
  LEFT JOIN vocab.concept c
    ON c.vocabulary_id = lc.vocabulary_id
   AND c.concept_code = lc.code
),
candidates AS (
  SELECT
    vocabulary_id,
    code,
    source_concept_id,
    source_concept_id AS target_concept_id,
    source_domain_id AS target_domain_id,
    'identity' AS relationship_id,
    1 AS relationship_priority
  FROM source_concepts
  WHERE source_standard_concept = 'S'
    AND source_invalid_reason IS NULL
  UNION ALL
  SELECT
    sc.vocabulary_id,
    sc.code,
    sc.source_concept_id,
    c2.concept_id AS target_concept_id,
    c2.domain_id AS target_domain_id,
    cr.relationship_id,
    CASE cr.relationship_id
      WHEN 'Concept replaced by' THEN 2
      WHEN 'Maps to' THEN 3
      ELSE 9
    END
  FROM source_concepts sc
  JOIN vocab.concept_relationship cr
    ON sc.source_concept_id = cr.concept_id_1
   AND cr.invalid_reason IS NULL
   AND cr.relationship_id IN ('Concept replaced by', 'Maps to')
  JOIN vocab.concept c2
    ON c2.concept_id = cr.concept_id_2
   AND c2.standard_concept = 'S'
   AND c2.invalid_reason IS NULL
),
deduplicated AS (
  SELECT * EXCLUDE (target_rn)
  FROM (
    SELECT *, ROW_NUMBER() OVER (
      PARTITION BY vocabulary_id, code, target_concept_id
      ORDER BY relationship_priority, source_concept_id
    ) AS target_rn
    FROM candidates
  )
  WHERE target_rn = 1
)
SELECT vocabulary_id, code, source_concept_id, target_concept_id, target_domain_id,
  relationship_priority
FROM deduplicated;

CREATE OR REPLACE TABLE map.lab_result_map AS
WITH ranked AS (
  SELECT *,
    MIN(relationship_priority) OVER (PARTITION BY vocabulary_id, code) AS best_priority,
    ROW_NUMBER() OVER (PARTITION BY vocabulary_id, code ORDER BY relationship_priority, target_concept_id) AS rn
  FROM map.lab_result_target_candidates
  WHERE target_domain_id IN ('Measurement', 'Observation', 'Procedure')
)
SELECT vocabulary_id, code, source_concept_id, target_concept_id, target_domain_id,
  rn = 1 AS is_primary_target
FROM ranked
WHERE relationship_priority = best_priority
  AND (relationship_priority = 3 OR rn = 1);

-- Use a source code's Maps to value target when it is unambiguous; retain 0
-- for multiple distinct targets rather than choosing one by concept ID.
CREATE OR REPLACE TABLE map.lab_result_value_map AS
WITH candidates AS (
  SELECT
    m.vocabulary_id,
    m.code,
    CASE WHEN MIN(v.concept_id) = MAX(v.concept_id) THEN MIN(v.concept_id) ELSE 0 END AS value_concept_id
  FROM map.lab_result_map m
  JOIN vocab.concept_relationship cr
    ON m.source_concept_id = cr.concept_id_1
   AND cr.relationship_id = 'Maps to value'
   AND cr.invalid_reason IS NULL
  JOIN vocab.concept v
    ON cr.concept_id_2 = v.concept_id
   AND v.standard_concept = 'S'
   AND v.invalid_reason IS NULL
  GROUP BY m.vocabulary_id, m.code
)
SELECT
  m.*,
  c.value_concept_id
FROM map.lab_result_map m
LEFT JOIN candidates c
  ON m.vocabulary_id = c.vocabulary_id
 AND m.code = c.code;

-- Vital-sign mapping table: resolve vital-sign codes to standard Measurement
-- concepts using the same replacement and "Maps to" logic used for labs.
CREATE OR REPLACE TABLE map.vitals_measurement_map AS
WITH source_concepts AS (
  SELECT
    vc.vocabulary_id,
    vc.code,
    c.concept_id AS source_concept_id,
    c.domain_id AS source_domain_id,
    c.standard_concept AS source_standard_concept,
    c.invalid_reason AS source_invalid_reason
  FROM map.vitals_codes vc
  LEFT JOIN vocab.concept c
    ON c.vocabulary_id = vc.vocabulary_id
   AND c.concept_code = vc.code
),
candidates AS (
  SELECT
    vocabulary_id,
    code,
    source_concept_id,
    source_concept_id AS target_concept_id,
    'identity' AS relationship_id,
    1 AS relationship_priority
  FROM source_concepts
  WHERE source_standard_concept = 'S'
    AND source_domain_id = 'Measurement'
    AND source_invalid_reason IS NULL
  UNION ALL
  SELECT
    sc.vocabulary_id,
    sc.code,
    sc.source_concept_id,
    c2.concept_id AS target_concept_id,
    cr.relationship_id,
    CASE cr.relationship_id
      WHEN 'Concept replaced by' THEN 2
      WHEN 'Maps to' THEN 3
      ELSE 9
    END
  FROM source_concepts sc
  JOIN vocab.concept_relationship cr
    ON sc.source_concept_id = cr.concept_id_1
   AND cr.invalid_reason IS NULL
   AND cr.relationship_id IN ('Concept replaced by', 'Maps to')
  JOIN vocab.concept c2
    ON c2.concept_id = cr.concept_id_2
   AND c2.standard_concept = 'S'
   AND c2.domain_id = 'Measurement'
   AND c2.invalid_reason IS NULL
),
deduplicated AS (
  SELECT * EXCLUDE (target_rn)
  FROM (
    SELECT *, ROW_NUMBER() OVER (
      PARTITION BY vocabulary_id, code, target_concept_id
      ORDER BY relationship_priority, source_concept_id
    ) AS target_rn
    FROM candidates
  )
  WHERE target_rn = 1
),
ranked AS (
  SELECT *,
    MIN(relationship_priority) OVER (PARTITION BY vocabulary_id, code) AS best_priority,
    ROW_NUMBER() OVER (PARTITION BY vocabulary_id, code ORDER BY relationship_priority, target_concept_id) AS rn
  FROM deduplicated
)
SELECT vocabulary_id, code, source_concept_id, target_concept_id,
  rn = 1 AS is_primary_target
FROM ranked
WHERE relationship_priority = best_priority
  AND (relationship_priority = 3 OR rn = 1);

CREATE OR REPLACE TABLE map.vitals_measurement_value_map AS
WITH candidates AS (
  SELECT
    m.vocabulary_id,
    m.code,
    CASE WHEN MIN(v.concept_id) = MAX(v.concept_id) THEN MIN(v.concept_id) ELSE 0 END AS value_concept_id
  FROM map.vitals_measurement_map m
  JOIN vocab.concept_relationship cr
    ON m.source_concept_id = cr.concept_id_1
   AND cr.relationship_id = 'Maps to value'
   AND cr.invalid_reason IS NULL
  JOIN vocab.concept v
    ON cr.concept_id_2 = v.concept_id
   AND v.standard_concept = 'S'
   AND v.invalid_reason IS NULL
  GROUP BY m.vocabulary_id, m.code
)
SELECT
  m.*,
  c.value_concept_id
FROM map.vitals_measurement_map m
LEFT JOIN candidates c
  ON m.vocabulary_id = c.vocabulary_id
 AND m.code = c.code;

-- Reviewed text-result mappings apply only to unambiguous categorical values.
CREATE OR REPLACE TABLE map.categorical_result_map AS
WITH names(source_value, concept_name) AS (
  VALUES
    ('positive', 'Positive'),
    ('negative', 'Negative'),
    ('unknown', 'Unknown')
)
SELECT n.source_value, c.concept_id AS value_concept_id
FROM names n
JOIN vocab.concept c
  ON c.vocabulary_id = 'LOINC'
 AND c.concept_name = n.concept_name
 AND c.standard_concept = 'S'
 AND c.domain_id = 'Meas Value'
 AND c.invalid_reason IS NULL;

-- Medication mapping table: retain every distinct winning "Maps to" Drug
-- target, which preserves combination-drug mappings without changing source
-- medication deduplication.
CREATE OR REPLACE TABLE map.medication_drug_map AS
WITH source_concepts AS (
  SELECT
    mc.vocabulary_id,
    mc.code,
    c.concept_id AS source_concept_id,
    c.domain_id AS source_domain_id,
    c.standard_concept AS source_standard_concept,
    c.invalid_reason AS source_invalid_reason
  FROM map.medication_codes mc
  LEFT JOIN vocab.concept c
    ON c.vocabulary_id = mc.vocabulary_id
   AND c.concept_code = mc.code
),
candidates AS (
  SELECT
    vocabulary_id,
    code,
    source_concept_id,
    source_concept_id AS target_concept_id,
    'identity' AS relationship_id,
    1 AS relationship_priority
  FROM source_concepts
  WHERE source_standard_concept = 'S'
    AND source_domain_id = 'Drug'
    AND source_invalid_reason IS NULL
  UNION ALL
  SELECT
    sc.vocabulary_id,
    sc.code,
    sc.source_concept_id,
    c2.concept_id AS target_concept_id,
    cr.relationship_id,
    CASE cr.relationship_id
      WHEN 'Concept replaced by' THEN 2
      WHEN 'Maps to' THEN 3
      ELSE 9
    END
  FROM source_concepts sc
  JOIN vocab.concept_relationship cr
    ON sc.source_concept_id = cr.concept_id_1
   AND cr.invalid_reason IS NULL
   AND cr.relationship_id IN ('Concept replaced by', 'Maps to')
  JOIN vocab.concept c2
    ON c2.concept_id = cr.concept_id_2
   AND c2.standard_concept = 'S'
   AND c2.domain_id = 'Drug'
   AND c2.invalid_reason IS NULL
),
deduplicated AS (
  SELECT * EXCLUDE (target_rn)
  FROM (
    SELECT *, ROW_NUMBER() OVER (
      PARTITION BY vocabulary_id, code, target_concept_id
      ORDER BY relationship_priority, source_concept_id
    ) AS target_rn
    FROM candidates
  )
  WHERE target_rn = 1
),
ranked AS (
  SELECT *,
    MIN(relationship_priority) OVER (PARTITION BY vocabulary_id, code) AS best_priority,
    ROW_NUMBER() OVER (PARTITION BY vocabulary_id, code ORDER BY relationship_priority, target_concept_id) AS rn
  FROM deduplicated
)
SELECT vocabulary_id, code, source_concept_id, target_concept_id,
  rn = 1 AS is_primary_target
FROM ranked
WHERE relationship_priority = best_priority
  AND (relationship_priority = 3 OR rn = 1);

-- Tumor mapping table: resolve tumor morphology and tumor-site codes to
-- cancer diagnosis concepts, preferring morphology before site when both exist.
CREATE OR REPLACE TABLE map.tumor_condition_map AS
WITH source_concepts AS (
  SELECT
    tc.vocabulary_id,
    tc.code,
    tc.priority,
    c.concept_id AS source_concept_id,
    c.domain_id AS source_domain_id,
    c.standard_concept AS source_standard_concept,
    c.invalid_reason AS source_invalid_reason
  FROM map.tumor_condition_codes tc
  LEFT JOIN vocab.concept c
    ON c.vocabulary_id = tc.vocabulary_id
   AND c.concept_code = tc.code
),
candidates AS (
  SELECT
    vocabulary_id,
    code,
    source_concept_id,
    source_concept_id AS target_concept_id,
    priority,
    1 AS relationship_priority
  FROM source_concepts
  WHERE source_standard_concept = 'S'
    AND source_domain_id = 'Condition'
    AND source_invalid_reason IS NULL
  UNION ALL
  SELECT
    sc.vocabulary_id,
    sc.code,
    sc.source_concept_id,
    c2.concept_id AS target_concept_id,
    sc.priority,
    CASE cr.relationship_id
      WHEN 'Concept replaced by' THEN 2
      WHEN 'Maps to' THEN 3
      ELSE 9
    END
  FROM source_concepts sc
  JOIN vocab.concept_relationship cr
    ON sc.source_concept_id = cr.concept_id_1
   AND cr.invalid_reason IS NULL
   AND cr.relationship_id IN ('Concept replaced by', 'Maps to')
  JOIN vocab.concept c2
    ON c2.concept_id = cr.concept_id_2
   AND c2.standard_concept = 'S'
   AND c2.domain_id = 'Condition'
   AND c2.invalid_reason IS NULL
),
ranked AS (
  SELECT *,
    ROW_NUMBER() OVER (PARTITION BY vocabulary_id, code ORDER BY priority, relationship_priority, target_concept_id) AS rn
  FROM candidates
)
SELECT vocabulary_id, code, source_concept_id, target_concept_id
FROM ranked
WHERE rn = 1;

-- Genomic mapping table: resolve genomic codes to standard Measurement
-- concepts where possible so rows without measurement concepts can later fall to
-- observation instead of being lost.
CREATE OR REPLACE TABLE map.genomic_measurement_map AS
WITH source_concepts AS (
  SELECT
    gc.vocabulary_id,
    gc.code,
    c.concept_id AS source_concept_id,
    c.domain_id AS source_domain_id,
    c.standard_concept AS source_standard_concept,
    c.invalid_reason AS source_invalid_reason
  FROM map.genomic_codes gc
  LEFT JOIN vocab.concept c
    ON c.vocabulary_id = gc.vocabulary_id
   AND c.concept_code = gc.code
),
candidates AS (
  SELECT
    vocabulary_id,
    code,
    source_concept_id,
    source_concept_id AS target_concept_id,
    'identity' AS relationship_id,
    1 AS relationship_priority
  FROM source_concepts
  WHERE source_standard_concept = 'S'
    AND source_domain_id = 'Measurement'
    AND source_invalid_reason IS NULL
  UNION ALL
  SELECT
    sc.vocabulary_id,
    sc.code,
    sc.source_concept_id,
    c2.concept_id AS target_concept_id,
    cr.relationship_id,
    CASE cr.relationship_id
      WHEN 'Concept replaced by' THEN 2
      WHEN 'Maps to' THEN 3
      ELSE 9
    END
  FROM source_concepts sc
  JOIN vocab.concept_relationship cr
    ON sc.source_concept_id = cr.concept_id_1
   AND cr.invalid_reason IS NULL
   AND cr.relationship_id IN ('Concept replaced by', 'Maps to')
  JOIN vocab.concept c2
    ON c2.concept_id = cr.concept_id_2
   AND c2.standard_concept = 'S'
   AND c2.domain_id = 'Measurement'
   AND c2.invalid_reason IS NULL
),
deduplicated AS (
  SELECT * EXCLUDE (target_rn)
  FROM (
    SELECT *, ROW_NUMBER() OVER (
      PARTITION BY vocabulary_id, code, target_concept_id
      ORDER BY relationship_priority, source_concept_id
    ) AS target_rn
    FROM candidates
  )
  WHERE target_rn = 1
),
ranked AS (
  SELECT *,
    MIN(relationship_priority) OVER (PARTITION BY vocabulary_id, code) AS best_priority,
    ROW_NUMBER() OVER (PARTITION BY vocabulary_id, code ORDER BY relationship_priority, target_concept_id) AS rn
  FROM deduplicated
)
SELECT vocabulary_id, code, source_concept_id, target_concept_id,
  rn = 1 AS is_primary_target
FROM ranked
WHERE relationship_priority = best_priority
  AND (relationship_priority = 3 OR rn = 1);

-- Oncology treatment mapping support: resolve each distinct oncology treatment source
-- code to its source concept row in the OMOP vocabulary.
CREATE OR REPLACE TABLE map.oncology_treatment_source_concepts AS
SELECT
  oc.vocabulary_id,
  oc.code,
  c.concept_id AS source_concept_id,
  c.domain_id AS source_domain_id,
  c.standard_concept AS source_standard_concept,
  c.invalid_reason AS source_invalid_reason
FROM map.oncology_treatment_codes oc
LEFT JOIN vocab.concept c
  ON c.vocabulary_id = oc.vocabulary_id
 AND c.concept_code = oc.code;

-- Oncology treatment mapping support: retain every distinct winning "Maps to"
-- target while keeping identity and replacement paths singular.
CREATE OR REPLACE TABLE map.oncology_treatment_target_candidates AS
WITH candidates AS (
  SELECT
    vocabulary_id,
    code,
    source_concept_id,
    source_concept_id AS target_concept_id,
    source_domain_id AS target_domain_id,
    1 AS relationship_priority
  FROM map.oncology_treatment_source_concepts
  WHERE source_standard_concept = 'S'
    AND source_invalid_reason IS NULL
  UNION ALL
  SELECT
    sc.vocabulary_id,
    sc.code,
    sc.source_concept_id,
    c2.concept_id AS target_concept_id,
    c2.domain_id AS target_domain_id,
    CASE cr.relationship_id
      WHEN 'Concept replaced by' THEN 2
      WHEN 'Maps to' THEN 3
      ELSE 9
    END
  FROM map.oncology_treatment_source_concepts sc
  JOIN vocab.concept_relationship cr
    ON sc.source_concept_id = cr.concept_id_1
   AND cr.invalid_reason IS NULL
   AND cr.relationship_id IN ('Concept replaced by', 'Maps to')
  JOIN vocab.concept c2
    ON c2.concept_id = cr.concept_id_2
   AND c2.standard_concept = 'S'
   AND c2.invalid_reason IS NULL
),
deduplicated AS (
  SELECT * EXCLUDE (target_rn)
  FROM (
    SELECT *, ROW_NUMBER() OVER (
      PARTITION BY vocabulary_id, code, target_concept_id
      ORDER BY relationship_priority, source_concept_id
    ) AS target_rn
    FROM candidates
  )
  WHERE target_rn = 1
),
ranked AS (
  SELECT *,
    MIN(relationship_priority) OVER (PARTITION BY vocabulary_id, code) AS best_priority,
    ROW_NUMBER() OVER (PARTITION BY vocabulary_id, code ORDER BY relationship_priority, target_concept_id) AS rn
  FROM deduplicated
)
SELECT vocabulary_id, code, source_concept_id, target_concept_id, target_domain_id
FROM ranked
WHERE relationship_priority = best_priority
  AND (relationship_priority = 3 OR rn = 1);

-- Oncology treatment mapping table: keep only oncology treatment targets that the current
-- ETL can route directly into supported OMOP domains.
CREATE OR REPLACE TABLE map.oncology_treatment_any_map AS
SELECT *,
  ROW_NUMBER() OVER (PARTITION BY vocabulary_id, code ORDER BY target_concept_id) = 1 AS is_primary_target
FROM map.oncology_treatment_target_candidates
WHERE target_domain_id IN ('Procedure', 'Drug', 'Observation');

CREATE OR REPLACE TABLE meta.unsupported_target_domains AS
WITH candidates AS (
  SELECT 'diagnosis' AS source_table, vocabulary_id, code, target_domain_id
  FROM map.diagnosis_target_candidates
  WHERE target_domain_id NOT IN ('Condition', 'Observation', 'Procedure', 'Measurement')
  UNION ALL
  SELECT 'procedure', vocabulary_id, code, target_domain_id
  FROM map.procedure_target_candidates
  WHERE target_domain_id NOT IN ('Condition', 'Procedure', 'Measurement', 'Observation', 'Drug', 'Device')
  UNION ALL
  SELECT 'lab_result', vocabulary_id, code, target_domain_id
  FROM map.lab_result_target_candidates
  WHERE target_domain_id NOT IN ('Measurement', 'Observation', 'Procedure')
  UNION ALL
  SELECT 'oncology_treatment', vocabulary_id, code, target_domain_id
  FROM map.oncology_treatment_target_candidates
  WHERE target_domain_id NOT IN ('Procedure', 'Drug', 'Observation')
)
SELECT source_table, target_domain_id, COUNT(*)::BIGINT AS distinct_source_codes
FROM (SELECT DISTINCT source_table, vocabulary_id, code, target_domain_id FROM candidates) AS distinct_candidates
GROUP BY source_table, target_domain_id;




-- >>> BATCH START

-- Heartbeat / status message for the event normalization and visit-linking phase.
SELECT 'Step 6: stage one batch of partitioned event tables with deterministic visit linkage' AS status_message;

-- Step 6 batch source layer: redefine the heavy event source objects so the
-- remainder of the SQL reads only the current batch_id slice from the
-- partition scratch DB instead of rescanning the original source views.
CREATE OR REPLACE VIEW stage.batch_diagnosis_src AS
SELECT * EXCLUDE (batch_id)
FROM partitiondb.diagnosis_partitioned
WHERE batch_id = CAST(getvariable('batch_remainder') AS UBIGINT);

CREATE OR REPLACE VIEW stage.batch_procedure_src AS
SELECT * EXCLUDE (batch_id)
FROM partitiondb.procedure_partitioned
WHERE batch_id = CAST(getvariable('batch_remainder') AS UBIGINT);

CREATE OR REPLACE VIEW stage.batch_lab_result_src AS
SELECT * EXCLUDE (batch_id)
FROM partitiondb.lab_result_partitioned
WHERE batch_id = CAST(getvariable('batch_remainder') AS UBIGINT);

CREATE OR REPLACE VIEW stage.batch_vitals_signs_src AS
SELECT * EXCLUDE (batch_id)
FROM partitiondb.vitals_signs_partitioned
WHERE batch_id = CAST(getvariable('batch_remainder') AS UBIGINT);

CREATE OR REPLACE VIEW stage.batch_medication_drug_src AS
SELECT * EXCLUDE (batch_id)
FROM partitiondb.medication_drug_partitioned
WHERE batch_id = CAST(getvariable('batch_remainder') AS UBIGINT);

CREATE OR REPLACE VIEW stage.batch_medication_ingredient_src AS
SELECT * EXCLUDE (batch_id)
FROM partitiondb.medication_ingredient_partitioned
WHERE batch_id = CAST(getvariable('batch_remainder') AS UBIGINT);

CREATE OR REPLACE VIEW stage.batch_tumor_src AS
SELECT * EXCLUDE (batch_id)
FROM partitiondb.tumor_partitioned
WHERE batch_id = CAST(getvariable('batch_remainder') AS UBIGINT);

CREATE OR REPLACE VIEW stage.batch_tumor_properties_src AS
SELECT * EXCLUDE (batch_id)
FROM partitiondb.tumor_properties_partitioned
WHERE batch_id = CAST(getvariable('batch_remainder') AS UBIGINT);

CREATE OR REPLACE VIEW stage.batch_oncology_treatment_src AS
SELECT * EXCLUDE (batch_id)
FROM partitiondb.oncology_treatment_partitioned
WHERE batch_id = CAST(getvariable('batch_remainder') AS UBIGINT);

CREATE OR REPLACE VIEW stage.batch_genomic_src AS
SELECT * EXCLUDE (batch_id)
FROM partitiondb.genomic_partitioned
WHERE batch_id = CAST(getvariable('batch_remainder') AS UBIGINT);

CREATE OR REPLACE VIEW stage.batch_chemo_lines_src AS
SELECT * EXCLUDE (batch_id)
FROM partitiondb.chemo_lines_partitioned
WHERE batch_id = CAST(getvariable('batch_remainder') AS UBIGINT);

-- Step 6 batch cohort: select the current stable patient slice using the
-- one-time patient_batch_map created in prep. This keeps batch membership
-- identical to the partitioning logic used for every heavy source domain.
CREATE OR REPLACE TABLE stage.batch_patient_cohort AS
SELECT patient_id
FROM stage.patient_batch_map
WHERE batch_id = CAST(getvariable('batch_remainder') AS UBIGINT);


-- Batch bridge: restrict the global person bridge to the current batch
-- so later patient joins stay local to the current patient slice.
CREATE OR REPLACE TABLE stage.batch_person_bridge AS
SELECT pb.*
FROM stage.person_bridge pb
JOIN stage.batch_patient_cohort b
  ON pb.patient_id = b.patient_id;

-- Batch bridge: restrict the global encounter bridge to the current
-- batch so all exact and interval visit-linkage work happens against the
-- smallest encounter map that can still produce correct visit_occurrence_id
-- assignments.
CREATE OR REPLACE TABLE stage.batch_encounter_map AS
SELECT em.*
FROM stage.encounter_map em
JOIN stage.batch_patient_cohort b
  ON em.patient_id = b.patient_id;

-- Diagnosis staging: normalize diagnosis events into one row set with parsed dates,
-- normalized vocabulary IDs, and a batch-local event_row_id used for mapping,
-- linkage, and batch-output bridge tables.
CREATE OR REPLACE TABLE stage.diagnosis_events_base AS
SELECT
  ROW_NUMBER() OVER () AS event_row_id,
  dsrc.patient_id,
  tnx_provenance_type(dsrc.source_id, dsrc.derived_by_TriNetX) AS provenance_type_concept_id,
  dsrc.encounter_id,
  map_vocab_id(dsrc.code_system) AS vocabulary_id,
  dsrc.code_system,
  dsrc.code,
  tnx_date(dsrc.date) AS event_date,
  tnx_datetime(dsrc.date) AS event_datetime,
  dsrc.principal_diagnosis_indicator,
  dsrc.admitting_diagnosis,
  dsrc.reason_for_visit
FROM stage.batch_diagnosis_src dsrc;

-- Procedure staging: normalize procedure events in the same pattern as diagnosis. This
-- block also corrects ICD-9 procedure code-system labels so they map to the
-- OMOP ICD9Proc vocabulary rather than the diagnosis vocabulary.
CREATE OR REPLACE TABLE stage.procedure_events_base AS
SELECT
  ROW_NUMBER() OVER () AS event_row_id,
  psrc.patient_id,
  tnx_provenance_type(psrc.source_id, psrc.derived_by_TriNetX) AS provenance_type_concept_id,
  psrc.encounter_id,
  CASE
    WHEN upper(trim(COALESCE(psrc.code_system, ''))) IN ('ICD-9-CM', 'ICD9CM', 'ICD9')
      THEN 'ICD9Proc'
    ELSE map_vocab_id(psrc.code_system)
  END AS vocabulary_id,
  psrc.code_system,
  psrc.code,
  tnx_date(psrc.date) AS event_date,
  tnx_datetime(psrc.date) AS event_datetime
FROM stage.batch_procedure_src psrc;

-- Laboratory staging: normalize laboratory rows and preserve both numeric and
-- text result values so the measurement build can populate either form later.
CREATE OR REPLACE TABLE stage.lab_result_events_base AS
SELECT
  ROW_NUMBER() OVER () AS event_row_id,
  lsrc.patient_id,
  tnx_provenance_type(lsrc.source_id, lsrc.derived_by_TriNetX) AS provenance_type_concept_id,
  lsrc.encounter_id,
  map_vocab_id(lsrc.code_system) AS vocabulary_id,
  lsrc.code_system,
  lsrc.code,
  tnx_date(lsrc.date) AS event_date,
  tnx_datetime(lsrc.date) AS event_datetime,
  lsrc.lab_result_num_val,
  lsrc.lab_result_text_val,
  lsrc.units_of_measure
FROM stage.batch_lab_result_src lsrc;

-- Vital-sign staging: normalize vital-sign rows and preserve both numeric and
-- text value fields for later measurement construction.
CREATE OR REPLACE TABLE stage.vitals_events_base AS
SELECT
  ROW_NUMBER() OVER () AS event_row_id,
  vsrc.patient_id,
  tnx_provenance_type(vsrc.source_id, vsrc.derived_by_TriNetX) AS provenance_type_concept_id,
  vsrc.encounter_id,
  map_vocab_id(vsrc.code_system) AS vocabulary_id,
  vsrc.code_system,
  vsrc.code,
  tnx_date(vsrc.date) AS event_date,
  tnx_datetime(vsrc.date) AS event_datetime,
  vsrc.value,
  vsrc.text_value,
  vsrc.units_of_measure
FROM stage.batch_vitals_signs_src vsrc;

-- Medication staging: normalize medication rows, retain the TriNetX unique_id,
-- and carry route, brand, strength, quantity, and days_supply forward for the
-- later cdm.drug_exposure build. Ingredient rows enter only after the
-- partition-phase anti-join against medication_drug unique_ids, with
-- product-level quantity and days_supply intentionally left null.
CREATE OR REPLACE TABLE stage.medication_events_base AS
SELECT
  ROW_NUMBER() OVER () AS event_row_id,
  m.*
FROM (
  SELECT
    'medication_drug'::VARCHAR AS source_table,
    msrc.patient_id,
    tnx_provenance_type(msrc.source_id, msrc.derived_by_TriNetX) AS provenance_type_concept_id,
    msrc.encounter_id,
    msrc.unique_id,
    map_vocab_id(msrc.code_system) AS vocabulary_id,
    msrc.code_system,
    msrc.code,
    tnx_date(msrc.start_date) AS event_date,
    tnx_datetime(msrc.start_date) AS event_datetime,
    msrc.route,
    msrc.brand,
    msrc.strength,
    TRY_CAST(msrc.quantity_dispensed AS DOUBLE) AS quantity_dispensed,
    TRY_CAST(msrc.days_supply AS INTEGER) AS days_supply
  FROM stage.batch_medication_drug_src msrc

  UNION ALL

  SELECT
    'medication_ingredient'::VARCHAR AS source_table,
    misrc.patient_id,
    tnx_provenance_type(misrc.source_id, misrc.derived_by_TriNetX) AS provenance_type_concept_id,
    misrc.encounter_id,
    misrc.unique_id,
    map_vocab_id(misrc.code_system) AS vocabulary_id,
    misrc.code_system,
    misrc.code,
    tnx_date(misrc.start_date) AS event_date,
    tnx_datetime(misrc.start_date) AS event_datetime,
    misrc.route,
    misrc.brand,
    misrc.strength,
    NULL::DOUBLE AS quantity_dispensed,
    NULL::INTEGER AS days_supply
  FROM stage.batch_medication_ingredient_src misrc
) m;

-- Oncology staging: normalize the tumor table so diagnosis site,
-- morphology, stage, and other tumor attributes are available in one row set.
CREATE OR REPLACE TABLE stage.tumor_base AS
SELECT
  ROW_NUMBER() OVER () AS event_row_id,
  tsrc.patient_id,
  tnx_provenance_type(tsrc.source_id, tsrc.derived_by_TriNetX) AS provenance_type_concept_id,
  tnx_date(tsrc.diagnosis_date) AS diagnosis_date,
  tnx_date(tsrc.observation_date) AS observation_date,
  map_vocab_id(tsrc.tumor_site_code_system) AS tumor_site_vocabulary_id,
  tsrc.tumor_site_code_system,
  tsrc.tumor_site_code,
  map_vocab_id(tsrc.morphology_code_system) AS morphology_vocabulary_id,
  tsrc.morphology_code_system,
  tsrc.morphology_code,
  map_vocab_id(tsrc.stage_code_system) AS stage_vocabulary_id,
  tsrc.stage_code_system,
  tsrc.stage_code,
  tsrc.tumor_size,
  tsrc.number_of_lymph_nodes,
  tsrc.metastatic
FROM stage.batch_tumor_src tsrc;

-- Oncology staging: normalize tumor property rows, which act as
-- cancer-specific modifiers and additional measurement-style facts.
CREATE OR REPLACE TABLE stage.tumor_properties_base AS
SELECT
  ROW_NUMBER() OVER () AS event_row_id,
  tpsrc.patient_id,
  tnx_provenance_type(tpsrc.source_id, tpsrc.derived_by_TriNetX) AS provenance_type_concept_id,
  tnx_date(tpsrc.diagnosis_date) AS diagnosis_date,
  tnx_date(tpsrc.observation_date) AS observation_date,
  map_vocab_id(tpsrc.tumor_site_code_system) AS tumor_site_vocabulary_id,
  tpsrc.tumor_site_code_system,
  tpsrc.tumor_site_code,
  map_vocab_id(tpsrc.morphology_code_system) AS morphology_vocabulary_id,
  tpsrc.morphology_code_system,
  tpsrc.morphology_code,
  map_vocab_id(tpsrc.tumor_property_code_system) AS tumor_property_vocabulary_id,
  tpsrc.tumor_property_code_system,
  tpsrc.tumor_property_code
FROM stage.batch_tumor_properties_src tpsrc;

-- Genomic staging: normalize genomic findings for later routing to
-- measurement or observation depending on vocabulary coverage.
CREATE OR REPLACE TABLE stage.genomic_base AS
SELECT
  ROW_NUMBER() OVER () AS event_row_id,
  gsrc.patient_id,
  tnx_provenance_type(gsrc.source_id, gsrc.derived_by_TriNetX) AS provenance_type_concept_id,
  map_vocab_id(gsrc.code_system) AS vocabulary_id,
  gsrc.code_system,
  gsrc.code,
  tnx_date(gsrc.test_date) AS event_date,
  tnx_datetime(gsrc.test_date) AS event_datetime
FROM stage.batch_genomic_src gsrc;

-- Oncology treatment staging: normalize treatment rows and retain the
-- diagnosis/tumor context that may later support episode construction.
CREATE OR REPLACE TABLE stage.oncology_treatment_base AS
SELECT
  ROW_NUMBER() OVER () AS event_row_id,
  osrc.patient_id,
  tnx_provenance_type(osrc.source_id, osrc.derived_by_TriNetX) AS provenance_type_concept_id,
  tnx_date(osrc.diagnosis_date) AS diagnosis_date,
  tnx_date(osrc.oncology_treatment_start_date) AS event_date,
  tnx_datetime(osrc.oncology_treatment_start_date) AS event_datetime,
  map_vocab_id(osrc.tumor_site_code_system) AS tumor_site_vocabulary_id,
  osrc.tumor_site_code_system,
  osrc.tumor_site_code,
  map_vocab_id(osrc.morphology_code_system) AS morphology_vocabulary_id,
  osrc.morphology_code_system,
  osrc.morphology_code,
  map_vocab_id(osrc.oncology_treatment_code_system) AS vocabulary_id,
  osrc.oncology_treatment_code_system,
  osrc.oncology_treatment_code
FROM stage.batch_oncology_treatment_src osrc;

-- Oncology staging: normalize chemotherapy line abstractions used to
-- create treatment episodes independent of individual drug/procedure rows.
CREATE OR REPLACE TABLE stage.chemo_lines_base AS
SELECT
  ROW_NUMBER() OVER () AS event_row_id,
  csrc.patient_id,
  tnx_date(csrc.start_date) AS event_date,
  tnx_datetime(csrc.start_date) AS event_datetime,
  csrc.line
FROM stage.batch_chemo_lines_src csrc;

-- Visit-link prep: split the batch encounter bridge into
-- the common one-row-per patient+encounter_id case and the rare ambiguous case.
-- Domain rows never use event date as a join filter; dates are only used below
-- to choose the best visit row when one encounter ID has multiple dated visits.
CREATE OR REPLACE TABLE stage.encounter_key_counts AS
SELECT
  patient_id,
  encounter_id,
  COUNT(*)::INTEGER AS candidate_count
FROM stage.batch_encounter_map
GROUP BY patient_id, encounter_id;

-- Fast path: most encounter keys should resolve to exactly one visit row, so
-- domain rows can attach visit_occurrence_id with a plain hash join and no
-- per-row window sort or date math.
CREATE OR REPLACE TABLE stage.encounter_map_unique AS
SELECT
  em.patient_id,
  em.encounter_id,
  em.visit_occurrence_id,
  em.person_id
FROM stage.batch_encounter_map em
JOIN stage.encounter_key_counts k
  ON em.patient_id = k.patient_id
 AND em.encounter_id = k.encounter_id
WHERE k.candidate_count = 1;

-- Ambiguous path: only keys with multiple visit rows need date-aware ranking.
-- The final link tables union the fast direct matches with one best-ranked
-- ambiguous match, so no source row is dropped for being outside a visit window.
CREATE OR REPLACE TABLE stage.encounter_map_ambiguous AS
SELECT
  em.patient_id,
  em.encounter_id,
  em.visit_occurrence_id,
  em.person_id,
  em.visit_start_date,
  em.visit_end_date
FROM stage.batch_encounter_map em
JOIN stage.encounter_key_counts k
  ON em.patient_id = k.patient_id
 AND em.encounter_id = k.encounter_id
WHERE k.candidate_count > 1;

-- Diagnosis visit linkage. The ambiguous branch prefers a visit window
-- containing the event date, then the closest start/end boundary, then the
-- stable visit_occurrence_id.
CREATE OR REPLACE TABLE stage.diagnosis_link AS
WITH direct AS (
  SELECT
    d.event_row_id,
    em.visit_occurrence_id,
    em.person_id
  FROM stage.diagnosis_events_base d
  JOIN stage.encounter_map_unique em
    ON d.patient_id = em.patient_id
   AND d.encounter_id = em.encounter_id
),
ambiguous_ranked AS (
  SELECT
    d.event_row_id,
    em.visit_occurrence_id,
    em.person_id,
    ROW_NUMBER() OVER (
      PARTITION BY d.event_row_id
      ORDER BY
        CASE WHEN d.event_date BETWEEN em.visit_start_date AND em.visit_end_date THEN 0 ELSE 1 END,
        CASE
          WHEN d.event_date IS NULL THEN 2147483647
          ELSE LEAST(
            abs(date_diff('day', em.visit_start_date, d.event_date)),
            abs(date_diff('day', em.visit_end_date, d.event_date))
          )
        END,
        em.visit_occurrence_id
    ) AS rn
  FROM stage.diagnosis_events_base d
  JOIN stage.encounter_map_ambiguous em
    ON d.patient_id = em.patient_id
   AND d.encounter_id = em.encounter_id
),
ambiguous AS (
  SELECT
    event_row_id,
    visit_occurrence_id,
    person_id
  FROM ambiguous_ranked
  WHERE rn = 1
)
SELECT * FROM direct
UNION ALL
SELECT * FROM ambiguous;

-- Procedure visit linkage, using the same fast/ambiguous split as diagnosis.
CREATE OR REPLACE TABLE stage.procedure_link AS
WITH direct AS (
  SELECT
    p.event_row_id,
    em.visit_occurrence_id,
    em.person_id
  FROM stage.procedure_events_base p
  JOIN stage.encounter_map_unique em
    ON p.patient_id = em.patient_id
   AND p.encounter_id = em.encounter_id
),
ambiguous_ranked AS (
  SELECT
    p.event_row_id,
    em.visit_occurrence_id,
    em.person_id,
    ROW_NUMBER() OVER (
      PARTITION BY p.event_row_id
      ORDER BY
        CASE WHEN p.event_date BETWEEN em.visit_start_date AND em.visit_end_date THEN 0 ELSE 1 END,
        CASE
          WHEN p.event_date IS NULL THEN 2147483647
          ELSE LEAST(
            abs(date_diff('day', em.visit_start_date, p.event_date)),
            abs(date_diff('day', em.visit_end_date, p.event_date))
          )
        END,
        em.visit_occurrence_id
    ) AS rn
  FROM stage.procedure_events_base p
  JOIN stage.encounter_map_ambiguous em
    ON p.patient_id = em.patient_id
   AND p.encounter_id = em.encounter_id
),
ambiguous AS (
  SELECT
    event_row_id,
    visit_occurrence_id,
    person_id
  FROM ambiguous_ranked
  WHERE rn = 1
)
SELECT * FROM direct
UNION ALL
SELECT * FROM ambiguous;

-- Laboratory visit linkage, using date-aware ranking only for ambiguous
-- encounter keys.
CREATE OR REPLACE TABLE stage.lab_link AS
WITH direct AS (
  SELECT
    l.event_row_id,
    em.visit_occurrence_id,
    em.person_id
  FROM stage.lab_result_events_base l
  JOIN stage.encounter_map_unique em
    ON l.patient_id = em.patient_id
   AND l.encounter_id = em.encounter_id
),
ambiguous_ranked AS (
  SELECT
    l.event_row_id,
    em.visit_occurrence_id,
    em.person_id,
    ROW_NUMBER() OVER (
      PARTITION BY l.event_row_id
      ORDER BY
        CASE WHEN l.event_date BETWEEN em.visit_start_date AND em.visit_end_date THEN 0 ELSE 1 END,
        CASE
          WHEN l.event_date IS NULL THEN 2147483647
          ELSE LEAST(
            abs(date_diff('day', em.visit_start_date, l.event_date)),
            abs(date_diff('day', em.visit_end_date, l.event_date))
          )
        END,
        em.visit_occurrence_id
    ) AS rn
  FROM stage.lab_result_events_base l
  JOIN stage.encounter_map_ambiguous em
    ON l.patient_id = em.patient_id
   AND l.encounter_id = em.encounter_id
),
ambiguous AS (
  SELECT
    event_row_id,
    visit_occurrence_id,
    person_id
  FROM ambiguous_ranked
  WHERE rn = 1
)
SELECT * FROM direct
UNION ALL
SELECT * FROM ambiguous;

-- Vital-sign visit linkage, using date-aware ranking only for ambiguous
-- encounter keys.
CREATE OR REPLACE TABLE stage.vitals_link AS
WITH direct AS (
  SELECT
    v.event_row_id,
    em.visit_occurrence_id,
    em.person_id
  FROM stage.vitals_events_base v
  JOIN stage.encounter_map_unique em
    ON v.patient_id = em.patient_id
   AND v.encounter_id = em.encounter_id
),
ambiguous_ranked AS (
  SELECT
    v.event_row_id,
    em.visit_occurrence_id,
    em.person_id,
    ROW_NUMBER() OVER (
      PARTITION BY v.event_row_id
      ORDER BY
        CASE WHEN v.event_date BETWEEN em.visit_start_date AND em.visit_end_date THEN 0 ELSE 1 END,
        CASE
          WHEN v.event_date IS NULL THEN 2147483647
          ELSE LEAST(
            abs(date_diff('day', em.visit_start_date, v.event_date)),
            abs(date_diff('day', em.visit_end_date, v.event_date))
          )
        END,
        em.visit_occurrence_id
    ) AS rn
  FROM stage.vitals_events_base v
  JOIN stage.encounter_map_ambiguous em
    ON v.patient_id = em.patient_id
   AND v.encounter_id = em.encounter_id
),
ambiguous AS (
  SELECT
    event_row_id,
    visit_occurrence_id,
    person_id
  FROM ambiguous_ranked
  WHERE rn = 1
)
SELECT * FROM direct
UNION ALL
SELECT * FROM ambiguous;

-- Medication visit linkage. Medication drug and ingredient rows share one
-- staged event stream, so one direct/ambiguous split handles both sources.
CREATE OR REPLACE TABLE stage.medication_link AS
WITH direct AS (
  SELECT
    m.event_row_id,
    em.visit_occurrence_id,
    em.person_id
  FROM stage.medication_events_base m
  JOIN stage.encounter_map_unique em
    ON m.patient_id = em.patient_id
   AND m.encounter_id = em.encounter_id
),
ambiguous_ranked AS (
  SELECT
    m.event_row_id,
    em.visit_occurrence_id,
    em.person_id,
    ROW_NUMBER() OVER (
      PARTITION BY m.event_row_id
      ORDER BY
        CASE WHEN m.event_date BETWEEN em.visit_start_date AND em.visit_end_date THEN 0 ELSE 1 END,
        CASE
          WHEN m.event_date IS NULL THEN 2147483647
          ELSE LEAST(
            abs(date_diff('day', em.visit_start_date, m.event_date)),
            abs(date_diff('day', em.visit_end_date, m.event_date))
          )
        END,
        em.visit_occurrence_id
    ) AS rn
  FROM stage.medication_events_base m
  JOIN stage.encounter_map_ambiguous em
    ON m.patient_id = em.patient_id
   AND m.encounter_id = em.encounter_id
),
ambiguous AS (
  SELECT
    event_row_id,
    visit_occurrence_id,
    person_id
  FROM ambiguous_ranked
  WHERE rn = 1
)
SELECT * FROM direct
UNION ALL
SELECT * FROM ambiguous;


-- Concept maps are built globally during partition and copied into each
-- isolated batch work DB, so batch workers only consume those reusable maps.
SELECT 'Step 7: reuse global concept maps' AS status_message;

-- Heartbeat / status message for the domain-feeder construction phase.
SELECT 'Step 8: build core and oncology feeder tables' AS status_message;

-- Diagnosis routing layer: resolve each linked diagnosis row once, preserving
-- rows without standard targets by routing them to Condition with concept_id 0.
CREATE OR REPLACE TABLE stage.diagnosis_route AS
SELECT
  dl.person_id,
  dl.visit_occurrence_id,
  CAST(getvariable('batch_id') AS BIGINT) AS batch_id,
  d.event_row_id,
  d.provenance_type_concept_id,
  'diagnosis'::VARCHAR AS source_table,
  COALESCE(m.is_primary_target, true) AS is_primary_target,
  COALESCE(m.target_domain_id, 'Condition')::VARCHAR AS route_domain_id,
  CASE WHEN m.target_domain_id IS NULL THEN 0 ELSE m.target_concept_id END::INTEGER AS route_concept_id,
  m.source_concept_id::INTEGER AS source_concept_id,
  source_code_value(d.code_system, d.code)::VARCHAR AS code,
  d.event_date,
  d.event_datetime,
  d.principal_diagnosis_indicator,
  d.admitting_diagnosis,
  d.reason_for_visit
FROM stage.diagnosis_events_base d
JOIN stage.diagnosis_link dl
  ON d.event_row_id = dl.event_row_id
LEFT JOIN map.diagnosis_any_map m
  ON d.vocabulary_id = m.vocabulary_id
 AND d.code = m.code;

-- Diagnosis feeder: turn routed diagnosis rows whose target domain is
-- Condition into the core condition-occurrence feeder. IDs are not assigned
-- here yet; they are assigned once later after all condition feeders are unioned.
CREATE OR REPLACE TABLE stage.condition_core AS
SELECT
  r.person_id,
  r.visit_occurrence_id,
  r.batch_id,
  r.event_row_id,
  r.source_table,
  r.route_concept_id AS condition_concept_id,
  r.event_date AS condition_start_date,
  r.event_datetime AS condition_start_datetime,
  NULL::DATE AS condition_end_date,
  NULL::TIMESTAMP AS condition_end_datetime,
  r.provenance_type_concept_id AS condition_type_concept_id,
  NULL::INTEGER AS condition_status_concept_id,
  NULL::VARCHAR AS stop_reason,
  r.code AS condition_source_value,
  r.source_concept_id AS condition_source_concept_id,
  r.principal_diagnosis_indicator,
  r.admitting_diagnosis,
  r.reason_for_visit
FROM stage.diagnosis_route r
WHERE r.route_domain_id = 'Condition';

-- Diagnosis feeder: some diagnosis source codes standardize to the
-- Observation domain rather than Condition, so they are preserved here for the
-- final observation union instead of being counted as failed maps.
CREATE OR REPLACE TABLE stage.observation_from_diagnosis AS
SELECT
  r.person_id,
  r.visit_occurrence_id,
  r.batch_id,
  r.event_row_id,
  r.source_table,
  r.route_concept_id AS observation_concept_id,
  r.event_date AS observation_date,
  r.event_datetime AS observation_datetime,
  r.provenance_type_concept_id AS observation_type_concept_id,
  NULL::DOUBLE AS value_as_number,
  NULL::VARCHAR AS value_as_string,
  NULL::INTEGER AS value_as_concept_id,
  NULL::INTEGER AS qualifier_concept_id,
  NULL::INTEGER AS unit_concept_id,
  r.code AS observation_source_value,
  r.source_concept_id AS observation_source_concept_id,
  NULL::VARCHAR AS unit_source_value,
  NULL::VARCHAR AS qualifier_source_value,
  r.reason_for_visit::VARCHAR AS value_source_value
FROM stage.diagnosis_route r
WHERE r.route_domain_id = 'Observation';

-- Diagnosis feeder: some diagnosis source codes standardize to the
-- Procedure domain, so they are staged here and folded into the final
-- procedure union later.
CREATE OR REPLACE TABLE stage.procedure_from_diagnosis AS
SELECT
  r.person_id,
  r.visit_occurrence_id,
  r.batch_id,
  r.event_row_id,
  r.source_table,
  r.route_concept_id AS procedure_concept_id,
  r.event_date AS procedure_date,
  r.event_datetime AS procedure_datetime,
  NULL::DATE AS procedure_end_date,
  NULL::TIMESTAMP AS procedure_end_datetime,
  r.provenance_type_concept_id AS procedure_type_concept_id,
  NULL::INTEGER AS modifier_concept_id,
  1::INTEGER AS quantity,
  r.code AS procedure_source_value,
  r.source_concept_id AS procedure_source_concept_id
FROM stage.diagnosis_route r
WHERE r.route_domain_id = 'Procedure';

-- Diagnosis feeder: some diagnosis source codes standardize to the
-- Measurement domain, so they are staged here and folded into the final
-- measurement union later.
CREATE OR REPLACE TABLE stage.measurement_from_diagnosis AS
SELECT
  r.person_id,
  r.visit_occurrence_id,
  r.batch_id,
  r.event_row_id,
  r.source_table,
  r.route_concept_id AS measurement_concept_id,
  r.event_date AS measurement_date,
  r.event_datetime AS measurement_datetime,
  r.provenance_type_concept_id AS measurement_type_concept_id,
  NULL::INTEGER AS operator_concept_id,
  NULL::DOUBLE AS value_as_number,
  NULL::INTEGER AS value_as_concept_id,
  NULL::INTEGER AS unit_concept_id,
  NULL::DOUBLE AS range_low,
  NULL::DOUBLE AS range_high,
  r.code AS measurement_source_value,
  r.source_concept_id AS measurement_source_concept_id,
  NULL::VARCHAR AS unit_source_value,
  NULL::INTEGER AS unit_source_concept_id,
  r.reason_for_visit::VARCHAR AS value_source_value
FROM stage.diagnosis_route r
WHERE r.route_domain_id = 'Measurement';

-- Procedure routing layer: resolve each linked procedure row once, preserving
-- rows without standard targets by routing them to Procedure with concept_id 0.
CREATE OR REPLACE TABLE stage.procedure_route AS
SELECT
  pl.person_id,
  pl.visit_occurrence_id,
  CAST(getvariable('batch_id') AS BIGINT) AS batch_id,
  p.event_row_id,
  p.provenance_type_concept_id,
  'procedure'::VARCHAR AS source_table,
  COALESCE(m.is_primary_target, true) AS is_primary_target,
  COALESCE(m.target_domain_id, 'Procedure')::VARCHAR AS route_domain_id,
  CASE WHEN m.target_domain_id IS NULL THEN 0 ELSE m.target_concept_id END::INTEGER AS route_concept_id,
  m.source_concept_id::INTEGER AS source_concept_id,
  source_code_value(p.code_system, p.code)::VARCHAR AS code,
  p.event_date,
  p.event_datetime
FROM stage.procedure_events_base p
JOIN stage.procedure_link pl
  ON p.event_row_id = pl.event_row_id
LEFT JOIN map.procedure_any_map m
  ON p.vocabulary_id = m.vocabulary_id
 AND p.code = m.code;

-- Procedure feeder: turn routed procedure rows whose target domain is
-- Procedure into the procedure feeder for later final numbering.
CREATE OR REPLACE TABLE stage.procedure_core AS
SELECT
  r.person_id,
  r.visit_occurrence_id,
  r.batch_id,
  r.event_row_id,
  r.source_table,
  r.route_concept_id AS procedure_concept_id,
  r.event_date AS procedure_date,
  r.event_datetime AS procedure_datetime,
  NULL::DATE AS procedure_end_date,
  NULL::TIMESTAMP AS procedure_end_datetime,
  r.provenance_type_concept_id AS procedure_type_concept_id,
  NULL::INTEGER AS modifier_concept_id,
  1::INTEGER AS quantity,
  r.code AS procedure_source_value,
  r.source_concept_id AS procedure_source_concept_id
FROM stage.procedure_route r
WHERE r.route_domain_id = 'Procedure';

-- Procedure feeder: some source procedure codes standardize to the
-- Measurement domain rather than Procedure, so they are staged separately here
-- and folded into the final measurement union later.
CREATE OR REPLACE TABLE stage.procedure_measurement_routed AS
SELECT
  r.person_id,
  r.visit_occurrence_id,
  r.batch_id,
  r.event_row_id,
  r.source_table,
  r.route_concept_id AS measurement_concept_id,
  r.event_date AS measurement_date,
  r.event_datetime AS measurement_datetime,
  r.provenance_type_concept_id AS measurement_type_concept_id,
  NULL::INTEGER AS operator_concept_id,
  NULL::DOUBLE AS value_as_number,
  NULL::INTEGER AS value_as_concept_id,
  NULL::INTEGER AS unit_concept_id,
  NULL::DOUBLE AS range_low,
  NULL::DOUBLE AS range_high,
  r.code AS measurement_source_value,
  r.source_concept_id AS measurement_source_concept_id,
  NULL::VARCHAR AS unit_source_value,
  NULL::INTEGER AS unit_source_concept_id,
  NULL::VARCHAR AS value_source_value
FROM stage.procedure_route r
WHERE r.route_domain_id = 'Measurement';

-- Procedure feeder: some procedure source codes standardize to the
-- Observation domain, so they are preserved here rather than discarded.
CREATE OR REPLACE TABLE stage.observation_from_procedure AS
SELECT
  r.person_id,
  r.visit_occurrence_id,
  r.batch_id,
  r.event_row_id,
  r.source_table,
  r.route_concept_id AS observation_concept_id,
  r.event_date AS observation_date,
  r.event_datetime AS observation_datetime,
  r.provenance_type_concept_id AS observation_type_concept_id,
  NULL::DOUBLE AS value_as_number,
  NULL::VARCHAR AS value_as_string,
  NULL::INTEGER AS value_as_concept_id,
  NULL::INTEGER AS qualifier_concept_id,
  NULL::INTEGER AS unit_concept_id,
  r.code AS observation_source_value,
  r.source_concept_id AS observation_source_concept_id,
  NULL::VARCHAR AS unit_source_value,
  NULL::VARCHAR AS qualifier_source_value,
  NULL::VARCHAR AS value_source_value
FROM stage.procedure_route r
WHERE r.route_domain_id = 'Observation';

-- Procedure feeder: some procedure source codes standardize to the Drug
-- domain, so they are staged here and folded into the final drug union later.
CREATE OR REPLACE TABLE stage.drug_from_procedure AS
SELECT
  r.person_id,
  r.visit_occurrence_id,
  r.batch_id,
  r.event_row_id,
  r.source_table,
  r.route_concept_id AS drug_concept_id,
  r.event_date AS drug_exposure_start_date,
  r.event_datetime AS drug_exposure_start_datetime,
  r.event_date AS drug_exposure_end_date,
  NULL::TIMESTAMP AS drug_exposure_end_datetime,
  NULL::DATE AS verbatim_end_date,
  r.provenance_type_concept_id AS drug_type_concept_id,
  NULL::VARCHAR AS stop_reason,
  NULL::INTEGER AS refills,
  NULL::DOUBLE AS quantity,
  NULL::INTEGER AS days_supply,
  NULL::VARCHAR AS sig,
  NULL::INTEGER AS route_concept_id,
  NULL::VARCHAR AS lot_number,
  r.code AS drug_source_value,
  r.source_concept_id AS drug_source_concept_id,
  NULL::VARCHAR AS route_source_value,
  NULL::VARCHAR AS dose_unit_source_value,
  NULL::VARCHAR AS unique_id,
  NULL::VARCHAR AS brand
FROM stage.procedure_route r
WHERE r.route_domain_id = 'Drug';

-- Procedure feeder: some procedure source codes standardize to the
-- Device domain, so they are staged here and folded into the final
-- device_exposure union later.
CREATE OR REPLACE TABLE stage.device_from_procedure AS
SELECT
  r.person_id,
  r.visit_occurrence_id,
  r.batch_id,
  r.event_row_id,
  r.source_table,
  r.route_concept_id AS device_concept_id,
  r.event_date AS device_exposure_start_date,
  r.event_datetime AS device_exposure_start_datetime,
  r.event_date AS device_exposure_end_date,
  NULL::TIMESTAMP AS device_exposure_end_datetime,
  r.provenance_type_concept_id AS device_type_concept_id,
  NULL::VARCHAR AS unique_device_id,
  1::INTEGER AS quantity,
  r.code AS device_source_value,
  r.source_concept_id AS device_source_concept_id
FROM stage.procedure_route r
WHERE r.route_domain_id = 'Device';

-- Laboratory feeder: retain the mapped domain and values for domain-specific
-- batch outputs.
CREATE OR REPLACE TABLE stage.lab_result_routed AS
SELECT
  ll.person_id,
  ll.visit_occurrence_id,
  CAST(getvariable('batch_id') AS BIGINT) AS batch_id,
  l.event_row_id,
  'lab_result'::VARCHAR AS source_table,
  COALESCE(m.is_primary_target, true) AS is_primary_target,
  COALESCE(m.target_domain_id, 'Measurement')::VARCHAR AS route_domain_id,
  COALESCE(m.target_concept_id, 0)::INTEGER AS measurement_concept_id,
  l.event_date AS measurement_date,
  l.event_datetime AS measurement_datetime,
  l.provenance_type_concept_id AS measurement_type_concept_id,
  NULL::INTEGER AS operator_concept_id,
  TRY_CAST(l.lab_result_num_val AS DOUBLE) AS value_as_number,
  CASE
    WHEN NULLIF(trim(CAST(l.lab_result_text_val AS VARCHAR)), '') IS NOT NULL
      THEN COALESCE(cv.value_concept_id, 0)
    ELSE m.value_concept_id
  END::INTEGER AS value_as_concept_id,
  CASE
    WHEN NULLIF(trim(CAST(l.units_of_measure AS VARCHAR)), '') IS NULL THEN NULL
    ELSE COALESCE(u.unit_concept_id, 0)
  END::INTEGER AS unit_concept_id,
  NULL::DOUBLE AS range_low,
  NULL::DOUBLE AS range_high,
  source_code_value(l.code_system, l.code)::VARCHAR AS measurement_source_value,
  m.source_concept_id::INTEGER AS measurement_source_concept_id,
  l.units_of_measure::VARCHAR AS unit_source_value,
  NULL::INTEGER AS unit_source_concept_id,
  l.lab_result_text_val::VARCHAR AS value_source_value
FROM stage.lab_result_events_base l
JOIN stage.lab_link ll
  ON l.event_row_id = ll.event_row_id
LEFT JOIN map.lab_result_value_map m
  ON l.vocabulary_id = m.vocabulary_id
 AND l.code = m.code
LEFT JOIN map.measurement_unit_map u
  ON trim(CAST(l.units_of_measure AS VARCHAR)) = u.source_unit_value
LEFT JOIN map.categorical_result_map cv
  ON lower(trim(CAST(l.lab_result_text_val AS VARCHAR))) = cv.source_value;

-- Vital-sign feeder: build the vital-sign measurement rows. As with labs,
-- these rows wait for one final measurement_id assignment after all feeders
-- are stacked together.
CREATE OR REPLACE TABLE stage.measurement_vitals_signs AS
SELECT
  vl.person_id,
  vl.visit_occurrence_id,
  CAST(getvariable('batch_id') AS BIGINT) AS batch_id,
  v.event_row_id,
  'vitals_signs'::VARCHAR AS source_table,
  COALESCE(m.is_primary_target, true) AS is_primary_target,
  COALESCE(m.target_concept_id, 0)::INTEGER AS measurement_concept_id,
  v.event_date AS measurement_date,
  v.event_datetime AS measurement_datetime,
  v.provenance_type_concept_id AS measurement_type_concept_id,
  NULL::INTEGER AS operator_concept_id,
  TRY_CAST(v.value AS DOUBLE) AS value_as_number,
  CASE
    WHEN NULLIF(trim(CAST(v.text_value AS VARCHAR)), '') IS NOT NULL
      THEN COALESCE(cv.value_concept_id, 0)
    ELSE m.value_concept_id
  END::INTEGER AS value_as_concept_id,
  CASE
    WHEN NULLIF(trim(CAST(v.units_of_measure AS VARCHAR)), '') IS NULL THEN NULL
    ELSE COALESCE(u.unit_concept_id, 0)
  END::INTEGER AS unit_concept_id,
  NULL::DOUBLE AS range_low,
  NULL::DOUBLE AS range_high,
  source_code_value(v.code_system, v.code)::VARCHAR AS measurement_source_value,
  m.source_concept_id::INTEGER AS measurement_source_concept_id,
  v.units_of_measure::VARCHAR AS unit_source_value,
  NULL::INTEGER AS unit_source_concept_id,
  v.text_value::VARCHAR AS value_source_value
FROM stage.vitals_events_base v
JOIN stage.vitals_link vl
  ON v.event_row_id = vl.event_row_id
LEFT JOIN map.vitals_measurement_value_map m
  ON v.vocabulary_id = m.vocabulary_id
 AND v.code = m.code
LEFT JOIN map.measurement_unit_map u
  ON trim(CAST(v.units_of_measure AS VARCHAR)) = u.source_unit_value
LEFT JOIN map.categorical_result_map cv
  ON lower(trim(CAST(v.text_value AS VARCHAR))) = cv.source_value;

-- Medication feeder: build the core drug-exposure rows from medication
-- events and derive the OMOP end date using days_supply when it is present.
CREATE OR REPLACE TABLE stage.drug_core AS
SELECT
  ml.person_id,
  ml.visit_occurrence_id,
  CAST(getvariable('batch_id') AS BIGINT) AS batch_id,
  m.event_row_id,
  m.source_table,
  COALESCE(dm.is_primary_target, true) AS is_primary_target,
  COALESCE(dm.target_concept_id, 0)::INTEGER AS drug_concept_id,
  m.event_date AS drug_exposure_start_date,
  m.event_datetime AS drug_exposure_start_datetime,
  CASE
    WHEN TRY_CAST(m.days_supply AS INTEGER) IS NOT NULL AND TRY_CAST(m.days_supply AS INTEGER) > 0
      THEN m.event_date + (TRY_CAST(m.days_supply AS INTEGER) - 1)
    ELSE m.event_date
  END AS drug_exposure_end_date,
  NULL::TIMESTAMP AS drug_exposure_end_datetime,
  NULL::DATE AS verbatim_end_date,
  m.provenance_type_concept_id AS drug_type_concept_id,
  NULL::VARCHAR AS stop_reason,
  NULL::INTEGER AS refills,
  m.quantity_dispensed AS quantity,
  CASE WHEN m.days_supply < 0 THEN NULL ELSE m.days_supply END AS days_supply,
  NULL::VARCHAR AS sig,
  NULL::INTEGER AS route_concept_id,
  NULL::VARCHAR AS lot_number,
  source_code_value(m.code_system, m.code)::VARCHAR AS drug_source_value,
  dm.source_concept_id::INTEGER AS drug_source_concept_id,
  m.route::VARCHAR AS route_source_value,
  m.strength::VARCHAR AS dose_unit_source_value,
  m.unique_id,
  m.brand
FROM stage.medication_events_base m
JOIN stage.medication_link ml
  ON m.event_row_id = ml.event_row_id
LEFT JOIN map.medication_drug_map dm
  ON m.vocabulary_id = dm.vocabulary_id
 AND m.code = dm.code
WHERE NOT getvariable('rule_06_enabled') OR m.days_supply IS NULL OR m.days_supply >= 0;

-- Oncology feeder: convert tumor diagnosis rows into additional
-- condition rows so cancer diagnoses join the same final condition table as
-- the core diagnosis domain.
CREATE OR REPLACE TABLE stage.tumor_condition AS
SELECT
  pb.person_id,
  NULL::BIGINT AS visit_occurrence_id,
  CAST(getvariable('batch_id') AS BIGINT) AS batch_id,
  t.event_row_id,
  'tumor'::VARCHAR AS source_table,
  COALESCE(tm.target_concept_id, ts.target_concept_id, 0)::INTEGER AS condition_concept_id,
  COALESCE(t.diagnosis_date, t.observation_date) AS condition_start_date,
  NULL::TIMESTAMP AS condition_start_datetime,
  NULL::DATE AS condition_end_date,
  NULL::TIMESTAMP AS condition_end_datetime,
  t.provenance_type_concept_id AS condition_type_concept_id,
  NULL::INTEGER AS condition_status_concept_id,
  NULL::VARCHAR AS stop_reason,
  CASE
    WHEN t.morphology_code IS NOT NULL THEN source_code_value(t.morphology_code_system, t.morphology_code)
    ELSE source_code_value(t.tumor_site_code_system, t.tumor_site_code)
  END::VARCHAR AS condition_source_value,
  COALESCE(tm.source_concept_id, ts.source_concept_id)::INTEGER AS condition_source_concept_id,
  NULL::VARCHAR AS principal_diagnosis_indicator,
  NULL::VARCHAR AS admitting_diagnosis,
  NULL::VARCHAR AS reason_for_visit
FROM stage.tumor_base t
JOIN stage.batch_person_bridge pb
  ON t.patient_id = pb.patient_id
LEFT JOIN map.tumor_condition_map tm
  ON t.morphology_vocabulary_id = tm.vocabulary_id
 AND t.morphology_code = tm.code
LEFT JOIN map.tumor_condition_map ts
  ON t.tumor_site_vocabulary_id = ts.vocabulary_id
 AND t.tumor_site_code = ts.code
WHERE COALESCE(tm.target_concept_id, ts.target_concept_id, 0) <> 0;

-- Oncology feeder: split tumor modifiers such as stage, tumor size,
-- lymph-node count, and metastatic status into measurement-style rows. These
-- values are preserved even when a direct standard concept is not yet assigned.
CREATE OR REPLACE TABLE stage.tumor_measurements AS
SELECT
  pb.person_id,
  NULL::BIGINT AS visit_occurrence_id,
  CAST(getvariable('batch_id') AS BIGINT) AS batch_id,
  t.event_row_id,
  'tumor'::VARCHAR AS source_table,
  0::INTEGER AS measurement_concept_id,
  COALESCE(t.observation_date, t.diagnosis_date) AS measurement_date,
  NULL::TIMESTAMP AS measurement_datetime,
  t.provenance_type_concept_id AS measurement_type_concept_id,
  NULL::INTEGER AS operator_concept_id,
  NULL::DOUBLE AS value_as_number,
  NULL::INTEGER AS value_as_concept_id,
  NULL::INTEGER AS unit_concept_id,
  NULL::DOUBLE AS range_low,
  NULL::DOUBLE AS range_high,
  source_code_value(t.stage_code_system, t.stage_code)::VARCHAR AS measurement_source_value,
  NULL::INTEGER AS measurement_source_concept_id,
  NULL::VARCHAR AS unit_source_value,
  NULL::INTEGER AS unit_source_concept_id,
  t.stage_code::VARCHAR AS value_source_value
FROM stage.tumor_base t
JOIN stage.batch_person_bridge pb
  ON t.patient_id = pb.patient_id
WHERE t.stage_code IS NOT NULL
UNION ALL
SELECT
  pb.person_id,
  NULL::BIGINT,
  CAST(getvariable('batch_id') AS BIGINT),
  t.event_row_id,
  'tumor',
  0,
  COALESCE(t.observation_date, t.diagnosis_date),
  NULL::TIMESTAMP,
  t.provenance_type_concept_id,
  NULL::INTEGER,
  NULL::DOUBLE,
  NULL::INTEGER,
  NULL::INTEGER,
  NULL::DOUBLE,
  NULL::DOUBLE,
  'tumor_size',
  NULL::INTEGER,
  NULL::VARCHAR,
  NULL::INTEGER,
  t.tumor_size::VARCHAR
FROM stage.tumor_base t
JOIN stage.batch_person_bridge pb
  ON t.patient_id = pb.patient_id
WHERE t.tumor_size IS NOT NULL
UNION ALL
SELECT
  pb.person_id,
  NULL::BIGINT,
  CAST(getvariable('batch_id') AS BIGINT),
  t.event_row_id,
  'tumor',
  0,
  COALESCE(t.observation_date, t.diagnosis_date),
  NULL::TIMESTAMP,
  t.provenance_type_concept_id,
  NULL::INTEGER,
  NULL::DOUBLE,
  NULL::INTEGER,
  NULL::INTEGER,
  NULL::DOUBLE,
  NULL::DOUBLE,
  'number_of_lymph_nodes',
  NULL::INTEGER,
  NULL::VARCHAR,
  NULL::INTEGER,
  t.number_of_lymph_nodes::VARCHAR
FROM stage.tumor_base t
JOIN stage.batch_person_bridge pb
  ON t.patient_id = pb.patient_id
WHERE t.number_of_lymph_nodes IS NOT NULL
UNION ALL
SELECT
  pb.person_id,
  NULL::BIGINT,
  CAST(getvariable('batch_id') AS BIGINT),
  t.event_row_id,
  'tumor',
  0,
  COALESCE(t.observation_date, t.diagnosis_date),
  NULL::TIMESTAMP,
  t.provenance_type_concept_id,
  NULL::INTEGER,
  NULL::DOUBLE,
  NULL::INTEGER,
  NULL::INTEGER,
  NULL::DOUBLE,
  NULL::DOUBLE,
  'metastatic',
  NULL::INTEGER,
  NULL::VARCHAR,
  NULL::INTEGER,
  t.metastatic::VARCHAR
FROM stage.tumor_base t
JOIN stage.batch_person_bridge pb
  ON t.patient_id = pb.patient_id
WHERE t.metastatic IS NOT NULL;

-- Oncology feeder: convert tumor property rows into measurement-style
-- facts so cancer modifiers survive into the final measurement union.
CREATE OR REPLACE TABLE stage.tumor_properties_measurements AS
SELECT
  pb.person_id,
  NULL::BIGINT AS visit_occurrence_id,
  CAST(getvariable('batch_id') AS BIGINT) AS batch_id,
  tp.event_row_id,
  'tumor_properties'::VARCHAR AS source_table,
  0::INTEGER AS measurement_concept_id,
  COALESCE(tp.observation_date, tp.diagnosis_date) AS measurement_date,
  NULL::TIMESTAMP AS measurement_datetime,
  tp.provenance_type_concept_id AS measurement_type_concept_id,
  NULL::INTEGER AS operator_concept_id,
  NULL::DOUBLE AS value_as_number,
  NULL::INTEGER AS value_as_concept_id,
  NULL::INTEGER AS unit_concept_id,
  NULL::DOUBLE AS range_low,
  NULL::DOUBLE AS range_high,
  source_code_value(tp.tumor_property_code_system, tp.tumor_property_code)::VARCHAR AS measurement_source_value,
  NULL::INTEGER AS measurement_source_concept_id,
  NULL::VARCHAR AS unit_source_value,
  NULL::INTEGER AS unit_source_concept_id,
  tp.tumor_property_code::VARCHAR AS value_source_value
FROM stage.tumor_properties_base tp
JOIN stage.batch_person_bridge pb
  ON tp.patient_id = pb.patient_id
WHERE tp.tumor_property_code IS NOT NULL;

-- Genomic feeder: build measurement-style rows for genomic findings
-- that do have a standard measurement mapping.
CREATE OR REPLACE TABLE stage.genomic_measurements AS
SELECT
  pb.person_id,
  NULL::BIGINT AS visit_occurrence_id,
  CAST(getvariable('batch_id') AS BIGINT) AS batch_id,
  g.event_row_id,
  'genomic'::VARCHAR AS source_table,
  gm.is_primary_target,
  COALESCE(gm.target_concept_id, 0)::INTEGER AS measurement_concept_id,
  g.event_date AS measurement_date,
  g.event_datetime AS measurement_datetime,
  g.provenance_type_concept_id AS measurement_type_concept_id,
  NULL::INTEGER AS operator_concept_id,
  NULL::DOUBLE AS value_as_number,
  NULL::INTEGER AS value_as_concept_id,
  NULL::INTEGER AS unit_concept_id,
  NULL::DOUBLE AS range_low,
  NULL::DOUBLE AS range_high,
  source_code_value(g.code_system, g.code)::VARCHAR AS measurement_source_value,
  gm.source_concept_id::INTEGER AS measurement_source_concept_id,
  NULL::VARCHAR AS unit_source_value,
  NULL::INTEGER AS unit_source_concept_id,
  g.code::VARCHAR AS value_source_value
FROM stage.genomic_base g
JOIN stage.batch_person_bridge pb
  ON g.patient_id = pb.patient_id
LEFT JOIN map.genomic_measurement_map gm
  ON g.vocabulary_id = gm.vocabulary_id
 AND g.code = gm.code
WHERE COALESCE(gm.target_concept_id, 0) <> 0;

-- Oncology treatment routing layer: resolve each oncology treatment row once,
-- preserving rows without standard targets by routing them to Observation with
-- concept_id 0.
CREATE OR REPLACE TABLE stage.oncology_treatment_route AS
SELECT
  pb.person_id,
  NULL::BIGINT AS visit_occurrence_id,
  CAST(getvariable('batch_id') AS BIGINT) AS batch_id,
  o.event_row_id,
  o.provenance_type_concept_id,
  'oncology_treatment'::VARCHAR AS source_table,
  COALESCE(m.is_primary_target, true) AS is_primary_target,
  COALESCE(m.target_domain_id, 'Observation')::VARCHAR AS route_domain_id,
  CASE WHEN m.target_domain_id IS NULL THEN 0 ELSE m.target_concept_id END::INTEGER AS route_concept_id,
  m.source_concept_id::INTEGER AS source_concept_id,
  source_code_value(o.oncology_treatment_code_system, o.oncology_treatment_code)::VARCHAR AS oncology_treatment_code,
  o.event_date,
  o.event_datetime
FROM stage.oncology_treatment_base o
JOIN stage.batch_person_bridge pb
  ON o.patient_id = pb.patient_id
LEFT JOIN map.oncology_treatment_any_map m
  ON o.vocabulary_id = m.vocabulary_id
 AND o.oncology_treatment_code = m.code;

-- Oncology treatment feeder: route oncology treatment rows whose mapped domain
-- is Procedure into the procedure feeder.
CREATE OR REPLACE TABLE stage.oncology_treatment_procedure AS
SELECT
  r.person_id,
  r.visit_occurrence_id,
  r.batch_id,
  r.event_row_id,
  r.source_table,
  r.route_concept_id AS procedure_concept_id,
  r.event_date AS procedure_date,
  r.event_datetime AS procedure_datetime,
  NULL::DATE AS procedure_end_date,
  NULL::TIMESTAMP AS procedure_end_datetime,
  r.provenance_type_concept_id AS procedure_type_concept_id,
  NULL::INTEGER AS modifier_concept_id,
  1::INTEGER AS quantity,
  r.oncology_treatment_code AS procedure_source_value,
  r.source_concept_id AS procedure_source_concept_id
FROM stage.oncology_treatment_route r
WHERE r.route_domain_id = 'Procedure';

-- Oncology treatment feeder: route oncology treatment rows whose mapped domain
-- is Drug into the drug feeder.
CREATE OR REPLACE TABLE stage.oncology_treatment_drug AS
SELECT
  r.person_id,
  r.visit_occurrence_id,
  r.batch_id,
  r.event_row_id,
  r.source_table,
  r.route_concept_id AS drug_concept_id,
  r.event_date AS drug_exposure_start_date,
  r.event_datetime AS drug_exposure_start_datetime,
  r.event_date AS drug_exposure_end_date,
  NULL::TIMESTAMP AS drug_exposure_end_datetime,
  NULL::DATE AS verbatim_end_date,
  r.provenance_type_concept_id AS drug_type_concept_id,
  NULL::VARCHAR AS stop_reason,
  NULL::INTEGER AS refills,
  NULL::DOUBLE AS quantity,
  NULL::INTEGER AS days_supply,
  NULL::VARCHAR AS sig,
  NULL::INTEGER AS route_concept_id,
  NULL::VARCHAR AS lot_number,
  r.oncology_treatment_code AS drug_source_value,
  r.source_concept_id AS drug_source_concept_id,
  NULL::VARCHAR AS route_source_value,
  NULL::VARCHAR AS dose_unit_source_value,
  NULL::VARCHAR AS unique_id,
  NULL::VARCHAR AS brand
FROM stage.oncology_treatment_route r
WHERE r.route_domain_id = 'Drug';

-- Oncology treatment feeder: route oncology treatment rows that map to
-- Observation, or default there when no more specific supported domain exists.
CREATE OR REPLACE TABLE stage.observation_from_oncology_treatment AS
SELECT
  r.person_id,
  r.visit_occurrence_id,
  r.batch_id,
  r.event_row_id,
  r.source_table,
  r.route_concept_id AS observation_concept_id,
  r.event_date AS observation_date,
  r.event_datetime AS observation_datetime,
  r.provenance_type_concept_id AS observation_type_concept_id,
  NULL::DOUBLE AS value_as_number,
  r.oncology_treatment_code AS value_as_string,
  NULL::INTEGER AS value_as_concept_id,
  NULL::INTEGER AS qualifier_concept_id,
  NULL::INTEGER AS unit_concept_id,
  r.oncology_treatment_code AS observation_source_value,
  r.source_concept_id AS observation_source_concept_id,
  NULL::VARCHAR AS unit_source_value,
  NULL::VARCHAR AS qualifier_source_value,
  r.oncology_treatment_code AS value_source_value
FROM stage.oncology_treatment_route r
WHERE r.route_domain_id = 'Observation';

-- Genomic feeder: preserve genomic rows that did not map to a
-- Measurement concept by carrying them into Observation instead of dropping
-- them from the ETL.
CREATE OR REPLACE TABLE stage.observation_from_genomic AS
SELECT
  pb.person_id,
  NULL::BIGINT AS visit_occurrence_id,
  CAST(getvariable('batch_id') AS BIGINT) AS batch_id,
  g.event_row_id,
  'genomic'::VARCHAR AS source_table,
  0::INTEGER AS observation_concept_id,
  g.event_date AS observation_date,
  g.event_datetime AS observation_datetime,
  g.provenance_type_concept_id AS observation_type_concept_id,
  NULL::DOUBLE AS value_as_number,
  source_code_value(g.code_system, g.code)::VARCHAR AS value_as_string,
  NULL::INTEGER AS value_as_concept_id,
  NULL::INTEGER AS qualifier_concept_id,
  NULL::INTEGER AS unit_concept_id,
  source_code_value(g.code_system, g.code)::VARCHAR AS observation_source_value,
  NULL::INTEGER AS observation_source_concept_id,
  NULL::VARCHAR AS unit_source_value,
  NULL::VARCHAR AS qualifier_source_value,
  g.code::VARCHAR AS value_source_value
FROM stage.genomic_base g
JOIN stage.batch_person_bridge pb
  ON g.patient_id = pb.patient_id
LEFT JOIN map.genomic_measurement_map gm
  ON g.vocabulary_id = gm.vocabulary_id
 AND g.code = gm.code
WHERE COALESCE(gm.target_concept_id, 0) = 0;

-- Episode feeder: stage disease and treatment episode candidates for
-- just the current patient batch. These rows are appended into the persistent
-- episode candidate accumulator below, then numbered once globally during the
-- finalize phase.
CREATE OR REPLACE TABLE stage.episode_candidates_batch AS
SELECT
  pb.person_id,
  CAST(getvariable('batch_id') AS BIGINT) AS batch_id,
  t.event_row_id,
  'tumor'::VARCHAR AS source_table,
  32533::INTEGER AS episode_concept_id,
  COALESCE(t.diagnosis_date, t.observation_date) AS episode_start_date,
  NULL::TIMESTAMP AS episode_start_datetime,
  NULL::DATE AS episode_end_date,
  NULL::TIMESTAMP AS episode_end_datetime,
  NULL::BIGINT AS episode_parent_id,
  NULL::INTEGER AS episode_number,
  0::INTEGER AS episode_object_concept_id,
  0::INTEGER AS episode_type_concept_id,
  CASE
    WHEN t.morphology_code IS NOT NULL THEN source_code_value(t.morphology_code_system, t.morphology_code)
    ELSE source_code_value(t.tumor_site_code_system, t.tumor_site_code)
  END::VARCHAR AS episode_source_value,
  NULL::INTEGER AS episode_source_concept_id
FROM stage.tumor_base t
JOIN stage.batch_person_bridge pb
  ON t.patient_id = pb.patient_id
UNION ALL
SELECT
  pb.person_id,
  CAST(getvariable('batch_id') AS BIGINT),
  o.event_row_id,
  'oncology_treatment',
  32531::INTEGER,
  o.event_date,
  o.event_datetime,
  NULL::DATE,
  NULL::TIMESTAMP,
  NULL::BIGINT,
  NULL::INTEGER,
  0::INTEGER,
  0::INTEGER,
  source_code_value(o.oncology_treatment_code_system, o.oncology_treatment_code)::VARCHAR,
  NULL::INTEGER
FROM stage.oncology_treatment_base o
JOIN stage.batch_person_bridge pb
  ON o.patient_id = pb.patient_id
UNION ALL
SELECT
  pb.person_id,
  CAST(getvariable('batch_id') AS BIGINT),
  c.event_row_id,
  'chemo_lines',
  32531::INTEGER,
  c.event_date,
  c.event_datetime,
  NULL::DATE,
  NULL::TIMESTAMP,
  NULL::BIGINT,
  c.line::INTEGER,
  0::INTEGER,
  0::INTEGER,
  ('line_' || c.line::VARCHAR)::VARCHAR,
  NULL::INTEGER
FROM stage.chemo_lines_base c
JOIN stage.batch_person_bridge pb
  ON c.patient_id = pb.patient_id;

-- Batch output: write the current batch's feeder rows to parquet files by
-- target domain, and by source table for domains finalized source-by-source.
-- This replaces the old append-into-one-big-table
-- design that made the work database grow throughout the run and slowed later
-- batches. Each batch now leaves physically independent scratch files on
-- NVMe, and source-partitioned finalize workers avoid unrelated files.
COPY (
  SELECT
    person_id,
    visit_occurrence_id,
    batch_id,
    event_row_id,
    source_table,
    condition_concept_id,
    condition_start_date,
    condition_start_datetime,
    condition_end_date,
    condition_end_datetime,
    condition_type_concept_id,
    condition_status_concept_id,
    stop_reason,
    condition_source_value,
    condition_source_concept_id,
    principal_diagnosis_indicator,
    admitting_diagnosis,
    reason_for_visit
  FROM stage.condition_core
  UNION ALL
  -- Procedure source codes with a standard Condition target retain the
  -- existing procedure event's visit linkage in condition_occurrence.
  SELECT
    person_id,
    visit_occurrence_id,
    batch_id,
    event_row_id,
    source_table,
    route_concept_id AS condition_concept_id,
    event_date AS condition_start_date,
    event_datetime AS condition_start_datetime,
    NULL::DATE AS condition_end_date,
    NULL::TIMESTAMP AS condition_end_datetime,
    provenance_type_concept_id AS condition_type_concept_id,
    NULL::INTEGER AS condition_status_concept_id,
    NULL::VARCHAR AS stop_reason,
    code AS condition_source_value,
    source_concept_id AS condition_source_concept_id,
    NULL::VARCHAR AS principal_diagnosis_indicator,
    NULL::VARCHAR AS admitting_diagnosis,
    NULL::VARCHAR AS reason_for_visit
  FROM stage.procedure_route
  WHERE route_domain_id = 'Condition'
  UNION ALL
  SELECT
    person_id,
    visit_occurrence_id,
    batch_id,
    event_row_id,
    source_table,
    condition_concept_id,
    condition_start_date,
    condition_start_datetime,
    condition_end_date,
    condition_end_datetime,
    condition_type_concept_id,
    condition_status_concept_id,
    stop_reason,
    condition_source_value,
    condition_source_concept_id,
    principal_diagnosis_indicator,
    admitting_diagnosis,
    reason_for_visit
  FROM stage.tumor_condition
) TO (
  getvariable('batch_output_dir')
  || '/condition/batch_'
  || printf('%06d', CAST(getvariable('batch_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

COPY (
  SELECT
    person_id,
    visit_occurrence_id,
    batch_id,
    event_row_id,
    source_table,
    procedure_concept_id,
    procedure_date,
    procedure_datetime,
    procedure_end_date,
    procedure_end_datetime,
    procedure_type_concept_id,
    modifier_concept_id,
    quantity,
    procedure_source_value,
    procedure_source_concept_id
  FROM stage.procedure_core
  UNION ALL
  SELECT
    person_id,
    visit_occurrence_id,
    batch_id,
    event_row_id,
    source_table,
    procedure_concept_id,
    procedure_date,
    procedure_datetime,
    procedure_end_date,
    procedure_end_datetime,
    procedure_type_concept_id,
    modifier_concept_id,
    quantity,
    procedure_source_value,
    procedure_source_concept_id
  FROM stage.procedure_from_diagnosis
  UNION ALL
  SELECT
    person_id,
    visit_occurrence_id,
    batch_id,
    event_row_id,
    source_table,
    measurement_concept_id,
    measurement_date,
    measurement_datetime,
    NULL::DATE,
    NULL::TIMESTAMP,
    measurement_type_concept_id,
    NULL::INTEGER,
    1::INTEGER,
    measurement_source_value,
    measurement_source_concept_id
  FROM stage.lab_result_routed
  WHERE route_domain_id = 'Procedure'
  UNION ALL
  SELECT
    person_id,
    visit_occurrence_id,
    batch_id,
    event_row_id,
    source_table,
    procedure_concept_id,
    procedure_date,
    procedure_datetime,
    procedure_end_date,
    procedure_end_datetime,
    procedure_type_concept_id,
    modifier_concept_id,
    quantity,
    procedure_source_value,
    procedure_source_concept_id
  FROM stage.oncology_treatment_procedure
) TO (
  getvariable('batch_output_dir')
  || '/procedure/batch_'
  || printf('%06d', CAST(getvariable('batch_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

COPY (
  SELECT
    person_id,
    visit_occurrence_id,
    batch_id,
    event_row_id,
    source_table,
    measurement_concept_id,
    measurement_date,
    measurement_datetime,
    measurement_type_concept_id,
    operator_concept_id,
    value_as_number,
    value_as_concept_id,
    unit_concept_id,
    range_low,
    range_high,
    measurement_source_value,
    measurement_source_concept_id,
    unit_source_value,
    unit_source_concept_id,
    value_source_value
  FROM stage.lab_result_routed
  WHERE route_domain_id = 'Measurement'
) TO (
  getvariable('batch_output_dir')
  || '/measurement/lab_result/batch_'
  || printf('%06d', CAST(getvariable('batch_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

COPY (
  SELECT
    person_id,
    visit_occurrence_id,
    batch_id,
    event_row_id,
    source_table,
    measurement_concept_id,
    measurement_date,
    measurement_datetime,
    measurement_type_concept_id,
    operator_concept_id,
    value_as_number,
    value_as_concept_id,
    unit_concept_id,
    range_low,
    range_high,
    measurement_source_value,
    measurement_source_concept_id,
    unit_source_value,
    unit_source_concept_id,
    value_source_value
  FROM stage.measurement_vitals_signs
) TO (
  getvariable('batch_output_dir')
  || '/measurement/vitals_signs/batch_'
  || printf('%06d', CAST(getvariable('batch_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

COPY (
  SELECT
    person_id,
    visit_occurrence_id,
    batch_id,
    event_row_id,
    source_table,
    measurement_concept_id,
    measurement_date,
    measurement_datetime,
    measurement_type_concept_id,
    operator_concept_id,
    value_as_number,
    value_as_concept_id,
    unit_concept_id,
    range_low,
    range_high,
    measurement_source_value,
    measurement_source_concept_id,
    unit_source_value,
    unit_source_concept_id,
    value_source_value
  FROM stage.measurement_from_diagnosis
) TO (
  getvariable('batch_output_dir')
  || '/measurement/diagnosis/batch_'
  || printf('%06d', CAST(getvariable('batch_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

COPY (
  SELECT
    person_id,
    visit_occurrence_id,
    batch_id,
    event_row_id,
    source_table,
    measurement_concept_id,
    measurement_date,
    measurement_datetime,
    measurement_type_concept_id,
    operator_concept_id,
    value_as_number,
    value_as_concept_id,
    unit_concept_id,
    range_low,
    range_high,
    measurement_source_value,
    measurement_source_concept_id,
    unit_source_value,
    unit_source_concept_id,
    value_source_value
  FROM stage.procedure_measurement_routed
) TO (
  getvariable('batch_output_dir')
  || '/measurement/procedure/batch_'
  || printf('%06d', CAST(getvariable('batch_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

COPY (
  SELECT
    person_id,
    visit_occurrence_id,
    batch_id,
    event_row_id,
    source_table,
    measurement_concept_id,
    measurement_date,
    measurement_datetime,
    measurement_type_concept_id,
    operator_concept_id,
    value_as_number,
    value_as_concept_id,
    unit_concept_id,
    range_low,
    range_high,
    measurement_source_value,
    measurement_source_concept_id,
    unit_source_value,
    unit_source_concept_id,
    value_source_value
  FROM stage.tumor_measurements
) TO (
  getvariable('batch_output_dir')
  || '/measurement/tumor/batch_'
  || printf('%06d', CAST(getvariable('batch_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

COPY (
  SELECT
    person_id,
    visit_occurrence_id,
    batch_id,
    event_row_id,
    source_table,
    measurement_concept_id,
    measurement_date,
    measurement_datetime,
    measurement_type_concept_id,
    operator_concept_id,
    value_as_number,
    value_as_concept_id,
    unit_concept_id,
    range_low,
    range_high,
    measurement_source_value,
    measurement_source_concept_id,
    unit_source_value,
    unit_source_concept_id,
    value_source_value
  FROM stage.tumor_properties_measurements
) TO (
  getvariable('batch_output_dir')
  || '/measurement/tumor_properties/batch_'
  || printf('%06d', CAST(getvariable('batch_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

COPY (
  SELECT
    person_id,
    visit_occurrence_id,
    batch_id,
    event_row_id,
    source_table,
    measurement_concept_id,
    measurement_date,
    measurement_datetime,
    measurement_type_concept_id,
    operator_concept_id,
    value_as_number,
    value_as_concept_id,
    unit_concept_id,
    range_low,
    range_high,
    measurement_source_value,
    measurement_source_concept_id,
    unit_source_value,
    unit_source_concept_id,
    value_source_value
  FROM stage.genomic_measurements
) TO (
  getvariable('batch_output_dir')
  || '/measurement/genomic/batch_'
  || printf('%06d', CAST(getvariable('batch_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

COPY (
  SELECT
    person_id,
    visit_occurrence_id,
    batch_id,
    event_row_id,
    source_table,
    drug_concept_id,
    drug_exposure_start_date,
    drug_exposure_start_datetime,
    drug_exposure_end_date,
    drug_exposure_end_datetime,
    verbatim_end_date,
    drug_type_concept_id,
    stop_reason,
    refills,
    quantity,
    days_supply,
    sig,
    route_concept_id,
    lot_number,
    drug_source_value,
    drug_source_concept_id,
    route_source_value,
    dose_unit_source_value,
    unique_id,
    brand
  FROM stage.drug_core
  WHERE source_table = 'medication_drug'
) TO (
  getvariable('batch_output_dir')
  || '/drug/medication_drug/batch_'
  || printf('%06d', CAST(getvariable('batch_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

COPY (
  SELECT
    person_id,
    visit_occurrence_id,
    batch_id,
    event_row_id,
    source_table,
    drug_concept_id,
    drug_exposure_start_date,
    drug_exposure_start_datetime,
    drug_exposure_end_date,
    drug_exposure_end_datetime,
    verbatim_end_date,
    drug_type_concept_id,
    stop_reason,
    refills,
    quantity,
    days_supply,
    sig,
    route_concept_id,
    lot_number,
    drug_source_value,
    drug_source_concept_id,
    route_source_value,
    dose_unit_source_value,
    unique_id,
    brand
  FROM stage.drug_core
  WHERE source_table = 'medication_ingredient'
) TO (
  getvariable('batch_output_dir')
  || '/drug/medication_ingredient/batch_'
  || printf('%06d', CAST(getvariable('batch_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

COPY (
  SELECT
    person_id,
    visit_occurrence_id,
    batch_id,
    event_row_id,
    source_table,
    drug_concept_id,
    drug_exposure_start_date,
    drug_exposure_start_datetime,
    drug_exposure_end_date,
    drug_exposure_end_datetime,
    verbatim_end_date,
    drug_type_concept_id,
    stop_reason,
    refills,
    quantity,
    days_supply,
    sig,
    route_concept_id,
    lot_number,
    drug_source_value,
    drug_source_concept_id,
    route_source_value,
    dose_unit_source_value,
    unique_id,
    brand
  FROM stage.drug_from_procedure
) TO (
  getvariable('batch_output_dir')
  || '/drug/procedure/batch_'
  || printf('%06d', CAST(getvariable('batch_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

COPY (
  SELECT
    person_id,
    visit_occurrence_id,
    batch_id,
    event_row_id,
    source_table,
    drug_concept_id,
    drug_exposure_start_date,
    drug_exposure_start_datetime,
    drug_exposure_end_date,
    drug_exposure_end_datetime,
    verbatim_end_date,
    drug_type_concept_id,
    stop_reason,
    refills,
    quantity,
    days_supply,
    sig,
    route_concept_id,
    lot_number,
    drug_source_value,
    drug_source_concept_id,
    route_source_value,
    dose_unit_source_value,
    unique_id,
    brand
  FROM stage.oncology_treatment_drug
) TO (
  getvariable('batch_output_dir')
  || '/drug/oncology_treatment/batch_'
  || printf('%06d', CAST(getvariable('batch_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

COPY (
  SELECT
    person_id,
    visit_occurrence_id,
    batch_id,
    event_row_id,
    source_table,
    device_concept_id,
    device_exposure_start_date,
    device_exposure_start_datetime,
    device_exposure_end_date,
    device_exposure_end_datetime,
    device_type_concept_id,
    unique_device_id,
    quantity,
    device_source_value,
    device_source_concept_id
  FROM stage.device_from_procedure
) TO (
  getvariable('batch_output_dir')
  || '/device/batch_'
  || printf('%06d', CAST(getvariable('batch_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

COPY (
  SELECT
    person_id,
    visit_occurrence_id,
    batch_id,
    event_row_id,
    source_table,
    observation_concept_id,
    observation_date,
    observation_datetime,
    observation_type_concept_id,
    value_as_number,
    value_as_string,
    value_as_concept_id,
    qualifier_concept_id,
    unit_concept_id,
    observation_source_value,
    observation_source_concept_id,
    unit_source_value,
    qualifier_source_value,
    value_source_value
  FROM stage.observation_from_diagnosis
) TO (
  getvariable('batch_output_dir')
  || '/observation/diagnosis/batch_'
  || printf('%06d', CAST(getvariable('batch_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

COPY (
  SELECT
    person_id,
    visit_occurrence_id,
    batch_id,
    event_row_id,
    source_table,
    observation_concept_id,
    observation_date,
    observation_datetime,
    observation_type_concept_id,
    value_as_number,
    value_as_string,
    value_as_concept_id,
    qualifier_concept_id,
    unit_concept_id,
    observation_source_value,
    observation_source_concept_id,
    unit_source_value,
    qualifier_source_value,
    value_source_value
  FROM stage.observation_from_procedure
) TO (
  getvariable('batch_output_dir')
  || '/observation/procedure/batch_'
  || printf('%06d', CAST(getvariable('batch_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

COPY (
  SELECT
    person_id,
    visit_occurrence_id,
    batch_id,
    event_row_id,
    source_table,
    observation_concept_id,
    observation_date,
    observation_datetime,
    observation_type_concept_id,
    value_as_number,
    value_as_string,
    value_as_concept_id,
    qualifier_concept_id,
    unit_concept_id,
    observation_source_value,
    observation_source_concept_id,
    unit_source_value,
    qualifier_source_value,
    value_source_value
  FROM stage.observation_from_oncology_treatment
) TO (
  getvariable('batch_output_dir')
  || '/observation/oncology_treatment/batch_'
  || printf('%06d', CAST(getvariable('batch_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

COPY (
  SELECT
    person_id,
    visit_occurrence_id,
    batch_id,
    event_row_id,
    source_table,
    observation_concept_id,
    observation_date,
    observation_datetime,
    observation_type_concept_id,
    value_as_number,
    value_as_string,
    value_as_concept_id,
    qualifier_concept_id,
    unit_concept_id,
    observation_source_value,
    observation_source_concept_id,
    unit_source_value,
    qualifier_source_value,
    value_source_value
  FROM stage.observation_from_genomic
) TO (
  getvariable('batch_output_dir')
  || '/observation/genomic/batch_'
  || printf('%06d', CAST(getvariable('batch_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

COPY (
  SELECT
    person_id,
    visit_occurrence_id,
    batch_id,
    event_row_id,
    source_table,
    measurement_concept_id AS observation_concept_id,
    measurement_date AS observation_date,
    measurement_datetime AS observation_datetime,
    measurement_type_concept_id AS observation_type_concept_id,
    value_as_number,
    value_source_value AS value_as_string,
    value_as_concept_id,
    NULL::INTEGER AS qualifier_concept_id,
    unit_concept_id,
    measurement_source_value AS observation_source_value,
    measurement_source_concept_id AS observation_source_concept_id,
    unit_source_value,
    NULL::VARCHAR AS qualifier_source_value,
    value_source_value
  FROM stage.lab_result_routed
  WHERE route_domain_id = 'Observation'
) TO (
  getvariable('batch_output_dir')
  || '/observation/lab_result/batch_'
  || printf('%06d', CAST(getvariable('batch_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

COPY (
  SELECT
    person_id,
    batch_id,
    event_row_id,
    source_table,
    episode_concept_id,
    episode_start_date,
    episode_start_datetime,
    episode_end_date,
    episode_end_datetime,
    episode_parent_id,
    episode_number,
    episode_object_concept_id,
    episode_type_concept_id,
    episode_source_value,
    episode_source_concept_id
  FROM stage.episode_candidates_batch
) TO (
  getvariable('batch_output_dir')
  || '/episode_candidates/batch_'
  || printf('%06d', CAST(getvariable('batch_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

-- Batch summary input: record how many source rows were processed in
-- this batch for each heavy source table.
INSERT INTO meta.batch_source_row_counts
SELECT CAST(getvariable('batch_id') AS BIGINT), 'diagnosis', COUNT(*)::BIGINT FROM stage.diagnosis_events_base
UNION ALL SELECT CAST(getvariable('batch_id') AS BIGINT), 'procedure', COUNT(*) FROM stage.procedure_events_base
UNION ALL SELECT CAST(getvariable('batch_id') AS BIGINT), 'lab_result', COUNT(*) FROM stage.lab_result_events_base
UNION ALL SELECT CAST(getvariable('batch_id') AS BIGINT), 'vitals_signs', COUNT(*) FROM stage.vitals_events_base
UNION ALL
SELECT CAST(getvariable('batch_id') AS BIGINT), source_table, COUNT(*)
FROM stage.medication_events_base
GROUP BY source_table
UNION ALL SELECT CAST(getvariable('batch_id') AS BIGINT), 'tumor', COUNT(*) FROM stage.tumor_base
UNION ALL SELECT CAST(getvariable('batch_id') AS BIGINT), 'tumor_properties', COUNT(*) FROM stage.tumor_properties_base
UNION ALL SELECT CAST(getvariable('batch_id') AS BIGINT), 'genomic', COUNT(*) FROM stage.genomic_base
UNION ALL SELECT CAST(getvariable('batch_id') AS BIGINT), 'oncology_treatment', COUNT(*) FROM stage.oncology_treatment_base
UNION ALL SELECT CAST(getvariable('batch_id') AS BIGINT), 'chemo_lines', COUNT(*) FROM stage.chemo_lines_base;

-- Batch summary input: count one primary routed target per source event so map
-- fan-out does not inflate source-event coverage percentages. Final-domain
-- policy filters can reduce actual CDM row counts after this routing summary.
INSERT INTO meta.batch_emitted_row_counts
SELECT CAST(getvariable('batch_id') AS BIGINT), 'diagnosis', COUNT(*)::BIGINT FROM stage.diagnosis_route WHERE is_primary_target
UNION ALL SELECT CAST(getvariable('batch_id') AS BIGINT), 'procedure', COUNT(*) FROM stage.procedure_route WHERE is_primary_target
UNION ALL SELECT CAST(getvariable('batch_id') AS BIGINT), 'lab_result', COUNT(*) FROM stage.lab_result_routed WHERE is_primary_target
UNION ALL SELECT CAST(getvariable('batch_id') AS BIGINT), 'vitals_signs', COUNT(*) FROM stage.measurement_vitals_signs WHERE is_primary_target
UNION ALL
SELECT CAST(getvariable('batch_id') AS BIGINT), source_table, COUNT(*)
FROM stage.drug_core
WHERE is_primary_target
GROUP BY source_table
UNION ALL SELECT CAST(getvariable('batch_id') AS BIGINT), 'tumor', COUNT(*) FROM stage.episode_candidates_batch WHERE source_table = 'tumor'
UNION ALL SELECT CAST(getvariable('batch_id') AS BIGINT), 'tumor_properties', COUNT(*) FROM stage.tumor_properties_measurements
UNION ALL SELECT CAST(getvariable('batch_id') AS BIGINT), 'genomic', (
  (SELECT COUNT(*)::BIGINT FROM stage.genomic_measurements WHERE is_primary_target)
  + (SELECT COUNT(*)::BIGINT FROM stage.observation_from_genomic)
)
UNION ALL SELECT CAST(getvariable('batch_id') AS BIGINT), 'oncology_treatment', COUNT(*) FROM stage.oncology_treatment_route WHERE is_primary_target
UNION ALL SELECT CAST(getvariable('batch_id') AS BIGINT), 'chemo_lines', COUNT(*) FROM stage.episode_candidates_batch WHERE source_table = 'chemo_lines';

-- Batch summary input: record how many emitted source events carried a
-- nonzero standard concept in their target CDM row. Structural rows that do
-- not depend on source-code mapping are counted as standard once emitted.
INSERT INTO meta.batch_standard_mapped_row_counts
SELECT CAST(getvariable('batch_id') AS BIGINT), 'diagnosis', COUNT(*)::BIGINT FROM stage.diagnosis_route WHERE is_primary_target AND route_concept_id <> 0
UNION ALL SELECT CAST(getvariable('batch_id') AS BIGINT), 'procedure', COUNT(*) FROM stage.procedure_route WHERE is_primary_target AND route_concept_id <> 0
UNION ALL SELECT CAST(getvariable('batch_id') AS BIGINT), 'lab_result', COUNT(*) FROM stage.lab_result_routed WHERE is_primary_target AND measurement_concept_id <> 0
UNION ALL SELECT CAST(getvariable('batch_id') AS BIGINT), 'vitals_signs', COUNT(*) FROM stage.measurement_vitals_signs WHERE is_primary_target AND measurement_concept_id <> 0
UNION ALL
SELECT CAST(getvariable('batch_id') AS BIGINT), source_table, COUNT(*)
FROM stage.drug_core
WHERE is_primary_target AND drug_concept_id <> 0
GROUP BY source_table
UNION ALL SELECT CAST(getvariable('batch_id') AS BIGINT), 'tumor', COUNT(*) FROM stage.tumor_condition WHERE condition_concept_id <> 0
UNION ALL SELECT CAST(getvariable('batch_id') AS BIGINT), 'tumor_properties', COUNT(*) FROM stage.tumor_properties_measurements WHERE measurement_concept_id <> 0
UNION ALL SELECT CAST(getvariable('batch_id') AS BIGINT), 'genomic', COUNT(*) FROM stage.genomic_measurements WHERE is_primary_target AND measurement_concept_id <> 0
UNION ALL SELECT CAST(getvariable('batch_id') AS BIGINT), 'oncology_treatment', COUNT(*) FROM stage.oncology_treatment_route WHERE is_primary_target AND route_concept_id <> 0
UNION ALL SELECT CAST(getvariable('batch_id') AS BIGINT), 'chemo_lines', COUNT(*) FROM stage.episode_candidates_batch WHERE source_table = 'chemo_lines';


-- Batch meta output: when batches run in isolated work DBs, shared meta tables
-- are intentionally not mutated concurrently. Export the compact per-batch
-- summaries to parquet so the wrapper can merge them into the main work DB
-- once all parallel batch workers finish.
COPY (
  SELECT *
  FROM meta.batch_source_row_counts
  WHERE batch_id = CAST(getvariable('batch_id') AS BIGINT)
) TO (
  getvariable('batch_meta_output_dir')
  || '/batch_source_row_counts/batch_'
  || printf('%06d', CAST(getvariable('batch_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

COPY (
  SELECT *
  FROM meta.batch_emitted_row_counts
  WHERE batch_id = CAST(getvariable('batch_id') AS BIGINT)
) TO (
  getvariable('batch_meta_output_dir')
  || '/batch_emitted_row_counts/batch_'
  || printf('%06d', CAST(getvariable('batch_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

COPY (
  SELECT *
  FROM meta.batch_standard_mapped_row_counts
  WHERE batch_id = CAST(getvariable('batch_id') AS BIGINT)
) TO (
  getvariable('batch_meta_output_dir')
  || '/batch_standard_mapped_row_counts/batch_'
  || printf('%06d', CAST(getvariable('batch_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);


-- >>> MERGE BATCH META START

SELECT 'Step 8b: merge compact per-batch metadata parquet outputs' AS status_message;

CREATE OR REPLACE TABLE meta.batch_source_row_counts AS
SELECT *
FROM read_parquet(getvariable('batch_meta_output_dir') || '/batch_source_row_counts/*.parquet', union_by_name = true);

CREATE OR REPLACE TABLE meta.batch_emitted_row_counts AS
SELECT *
FROM read_parquet(getvariable('batch_meta_output_dir') || '/batch_emitted_row_counts/*.parquet', union_by_name = true);

CREATE OR REPLACE TABLE meta.batch_standard_mapped_row_counts AS
SELECT *
FROM read_parquet(getvariable('batch_meta_output_dir') || '/batch_standard_mapped_row_counts/*.parquet', union_by_name = true);


-- >>> FINALIZE START

-- Heartbeat / status message for the final-union and final-ID-assignment phase.
SELECT 'Step 9: finalize CDM tables from file-based batch outputs' AS status_message;

-- Finalize prep: expose the persisted batch-written episode candidates as one
-- logical view so the later oncology extension steps can compute bridge-source
-- overlap without first rebuilding a giant in-database accumulator table.
CREATE OR REPLACE VIEW stage.episode_candidates AS
SELECT *
FROM read_parquet(getvariable('batch_output_dir') || '/episode_candidates/*.parquet', union_by_name = true);

-- >>> FINALIZE CONDITION PLAN START

-- Finalize sub-phase status: condition_occurrence is finalized first because
-- later oncology episode links may need the final condition IDs.
SELECT 'Step 9a-plan: plan parallel cdm.condition_occurrence finalize' AS status_message;

DROP TABLE IF EXISTS meta.resume_condition_chunk_plan;
DROP TABLE IF EXISTS cdm.condition_occurrence;
DROP TABLE IF EXISTS stage.condition_id_bridge;
DROP VIEW IF EXISTS stage.condition_all;

CREATE OR REPLACE VIEW stage.condition_all AS
SELECT *
FROM read_parquet(getvariable('batch_output_dir') || '/condition/*.parquet', union_by_name = true)
WHERE NOT getvariable('rule_04_enabled') OR COALESCE(condition_concept_id, 0) <> 0;

CREATE OR REPLACE TABLE meta.resume_condition_chunk_plan AS
WITH chunk_counts AS (
  SELECT
    FLOOR((person_id - 1) / CAST(getvariable('condition_person_chunk_size') AS DOUBLE))::BIGINT AS chunk_id,
    MIN(person_id) AS min_person_id,
    MAX(person_id) AS max_person_id,
    COUNT(*)::BIGINT AS row_count
  FROM stage.condition_all
  GROUP BY 1
),
ordered AS (
  SELECT
    chunk_id,
    min_person_id,
    max_person_id,
    row_count,
    COALESCE(
      SUM(row_count) OVER (
        ORDER BY chunk_id
        ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
      ),
      0
    ) + 1 AS condition_id_start,
    SUM(row_count) OVER (
      ORDER BY chunk_id
      ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS condition_id_end
  FROM chunk_counts
)
SELECT *
FROM ordered
ORDER BY chunk_id;

WITH checked AS (
  SELECT
    row_count,
    condition_id_start,
    condition_id_end,
    LAG(condition_id_end) OVER (ORDER BY chunk_id) AS previous_condition_id_end
  FROM meta.resume_condition_chunk_plan
)
SELECT CASE
  WHEN EXISTS (
    SELECT 1
    FROM checked
    WHERE row_count <> condition_id_end - condition_id_start + 1
       OR condition_id_start <> COALESCE(previous_condition_id_end, 0) + 1
  )
  THEN error('condition_occurrence chunk plan validation failed: non-contiguous or mis-sized ID range')
  ELSE 'Step 9a-plan-validate: condition_occurrence chunk ID ranges are contiguous'
END AS status_message;

-- Keep both assemble globs valid even when this domain has no chunks.
COPY (SELECT
  NULL::BIGINT AS condition_occurrence_id,
  person_id::BIGINT AS person_id,
  condition_concept_id::INTEGER AS condition_concept_id,
  condition_start_date,
  condition_start_datetime,
  condition_end_date,
  condition_end_datetime,
  condition_type_concept_id::INTEGER AS condition_type_concept_id,
  condition_status_concept_id::INTEGER AS condition_status_concept_id,
  stop_reason::VARCHAR AS stop_reason,
  NULL::BIGINT AS provider_id,
  visit_occurrence_id::BIGINT AS visit_occurrence_id,
  NULL::BIGINT AS visit_detail_id,
  condition_source_value::VARCHAR AS condition_source_value,
  condition_source_concept_id::INTEGER AS condition_source_concept_id,
  NULL::VARCHAR AS condition_status_source_value
FROM stage.condition_all
WHERE false) TO (
  getvariable('finalize_output_dir') || '/condition/empty.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);
COPY (SELECT NULL::BIGINT AS condition_occurrence_id, NULL::BIGINT AS batch_id,
             NULL::VARCHAR AS source_table, NULL::BIGINT AS event_row_id
      WHERE false) TO (
  getvariable('finalize_output_dir') || '/condition_bridge/empty.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

CHECKPOINT;

-- >>> FINALIZE CONDITION CHUNK START

SELECT
  'Step 9a-chunk: write numbered cdm.condition_occurrence chunk '
  || CAST(getvariable('resume_chunk_id') AS VARCHAR) AS status_message;

CREATE OR REPLACE TEMP TABLE resume_condition_chunk_numbered AS
WITH chunk_plan AS (
  SELECT *
  FROM meta.resume_condition_chunk_plan
  WHERE chunk_id = CAST(getvariable('resume_chunk_id') AS BIGINT)
)
SELECT
  cp.condition_id_start - 1
    + ROW_NUMBER() OVER (
        ORDER BY
          c.person_id,
          c.condition_start_date,
          COALESCE(c.condition_start_datetime, TIMESTAMP '1900-01-01 00:00:00'),
          c.source_table,
          c.batch_id,
          c.event_row_id,
          c.condition_concept_id
      ) AS condition_occurrence_id,
  c.*
FROM stage.condition_all c
JOIN chunk_plan cp
  ON FLOOR((c.person_id - 1) / CAST(getvariable('condition_person_chunk_size') AS DOUBLE))::BIGINT = cp.chunk_id;

WITH chunk_plan AS (
  SELECT *
  FROM meta.resume_condition_chunk_plan
  WHERE chunk_id = CAST(getvariable('resume_chunk_id') AS BIGINT)
),
chunk_stats AS (
  SELECT
    COUNT(*)::BIGINT AS row_count,
    MIN(condition_occurrence_id)::BIGINT AS min_condition_occurrence_id,
    MAX(condition_occurrence_id)::BIGINT AS max_condition_occurrence_id
  FROM resume_condition_chunk_numbered
)
SELECT CASE
  WHEN s.row_count <> p.row_count
    OR s.min_condition_occurrence_id <> p.condition_id_start
    OR s.max_condition_occurrence_id <> p.condition_id_end
  THEN error('condition_occurrence chunk validation failed: row count or ID range mismatch')
  ELSE 'Step 9a-chunk-validate: condition_occurrence chunk row count and ID range match plan'
END AS status_message
FROM chunk_plan p
CROSS JOIN chunk_stats s;

COPY (
  SELECT
    condition_occurrence_id::BIGINT AS condition_occurrence_id,
    person_id::BIGINT AS person_id,
    condition_concept_id::INTEGER AS condition_concept_id,
    condition_start_date,
    condition_start_datetime,
    condition_end_date,
    condition_end_datetime,
    condition_type_concept_id::INTEGER AS condition_type_concept_id,
    condition_status_concept_id::INTEGER AS condition_status_concept_id,
    stop_reason::VARCHAR AS stop_reason,
    NULL::BIGINT AS provider_id,
    visit_occurrence_id::BIGINT AS visit_occurrence_id,
    NULL::BIGINT AS visit_detail_id,
    condition_source_value::VARCHAR AS condition_source_value,
    condition_source_concept_id::INTEGER AS condition_source_concept_id,
    NULL::VARCHAR AS condition_status_source_value
  FROM resume_condition_chunk_numbered
) TO (
  getvariable('finalize_output_dir')
  || '/condition/chunk_'
  || printf('%06d', CAST(getvariable('resume_chunk_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

COPY (
  SELECT condition_occurrence_id, batch_id, source_table, event_row_id
  FROM resume_condition_chunk_numbered
) TO (
  getvariable('finalize_output_dir')
  || '/condition_bridge/chunk_'
  || printf('%06d', CAST(getvariable('resume_chunk_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

DROP TABLE IF EXISTS resume_condition_chunk_numbered;
CHECKPOINT;

-- >>> FINALIZE CONDITION ASSEMBLE START

SELECT 'Step 9a-assemble: assemble cdm.condition_occurrence from numbered chunks' AS status_message;

CREATE OR REPLACE TABLE cdm.condition_occurrence AS
SELECT *
FROM read_parquet(getvariable('finalize_output_dir') || '/condition/*.parquet', union_by_name = true);

CREATE OR REPLACE TABLE stage.condition_id_bridge AS
SELECT *
FROM read_parquet(getvariable('finalize_output_dir') || '/condition_bridge/*.parquet', union_by_name = true);

WITH expected AS (
  SELECT
    COALESCE(SUM(row_count), 0)::BIGINT AS row_count,
    MIN(condition_id_start)::BIGINT AS min_condition_occurrence_id,
    MAX(condition_id_end)::BIGINT AS max_condition_occurrence_id
  FROM meta.resume_condition_chunk_plan
),
actual AS (
  SELECT
    (SELECT COUNT(*)::BIGINT FROM cdm.condition_occurrence) AS row_count,
    (SELECT COUNT(*)::BIGINT FROM stage.condition_id_bridge) AS bridge_row_count,
    (SELECT MIN(condition_occurrence_id)::BIGINT FROM cdm.condition_occurrence) AS min_condition_occurrence_id,
    (SELECT MAX(condition_occurrence_id)::BIGINT FROM cdm.condition_occurrence) AS max_condition_occurrence_id
)
SELECT CASE
  WHEN a.row_count <> e.row_count
    OR a.bridge_row_count <> e.row_count
    OR (e.row_count > 0 AND (
         a.min_condition_occurrence_id <> e.min_condition_occurrence_id
      OR a.max_condition_occurrence_id <> e.max_condition_occurrence_id
    ))
  THEN error('condition_occurrence assemble validation failed: final row count, bridge count, or ID range mismatch')
  ELSE 'Step 9a-assemble-validate: condition_occurrence final counts and ID range match plan'
END AS status_message
FROM expected e
CROSS JOIN actual a;

DROP VIEW IF EXISTS stage.condition_all;
DROP TABLE IF EXISTS meta.resume_condition_chunk_plan;
CHECKPOINT;

-- >>> FINALIZE PROCEDURE PLAN START

-- Finalize sub-phase status: procedure_occurrence is finalized next so its ID
-- bridge is available before episode_event is built.
SELECT 'Step 9b-plan: plan parallel cdm.procedure_occurrence finalize' AS status_message;

DROP TABLE IF EXISTS meta.resume_procedure_chunk_plan;
DROP TABLE IF EXISTS cdm.procedure_occurrence;
DROP TABLE IF EXISTS stage.procedure_id_bridge;
DROP VIEW IF EXISTS stage.procedure_all;

CREATE OR REPLACE VIEW stage.procedure_all AS
SELECT *
FROM read_parquet(getvariable('batch_output_dir') || '/procedure/*.parquet', union_by_name = true)
WHERE NOT getvariable('rule_04_enabled') OR COALESCE(procedure_concept_id, 0) <> 0;

CREATE OR REPLACE TABLE meta.resume_procedure_chunk_plan AS
WITH chunk_counts AS (
  SELECT
    FLOOR((person_id - 1) / CAST(getvariable('procedure_person_chunk_size') AS DOUBLE))::BIGINT AS chunk_id,
    MIN(person_id) AS min_person_id,
    MAX(person_id) AS max_person_id,
    COUNT(*)::BIGINT AS row_count
  FROM stage.procedure_all
  GROUP BY 1
),
ordered AS (
  SELECT
    chunk_id,
    min_person_id,
    max_person_id,
    row_count,
    COALESCE(
      SUM(row_count) OVER (
        ORDER BY chunk_id
        ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
      ),
      0
    ) + 1 AS procedure_id_start,
    SUM(row_count) OVER (
      ORDER BY chunk_id
      ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS procedure_id_end
  FROM chunk_counts
)
SELECT *
FROM ordered
ORDER BY chunk_id;

WITH checked AS (
  SELECT
    row_count,
    procedure_id_start,
    procedure_id_end,
    LAG(procedure_id_end) OVER (ORDER BY chunk_id) AS previous_procedure_id_end
  FROM meta.resume_procedure_chunk_plan
)
SELECT CASE
  WHEN EXISTS (
    SELECT 1
    FROM checked
    WHERE row_count <> procedure_id_end - procedure_id_start + 1
       OR procedure_id_start <> COALESCE(previous_procedure_id_end, 0) + 1
  )
  THEN error('procedure_occurrence chunk plan validation failed: non-contiguous or mis-sized ID range')
  ELSE 'Step 9b-plan-validate: procedure_occurrence chunk ID ranges are contiguous'
END AS status_message;

-- Keep both assemble globs valid even when this domain has no chunks.
COPY (SELECT
  NULL::BIGINT AS procedure_occurrence_id,
  person_id::BIGINT AS person_id,
  procedure_concept_id::INTEGER AS procedure_concept_id,
  procedure_date,
  procedure_datetime,
  procedure_end_date,
  procedure_end_datetime,
  procedure_type_concept_id::INTEGER AS procedure_type_concept_id,
  modifier_concept_id::INTEGER AS modifier_concept_id,
  quantity::INTEGER AS quantity,
  NULL::BIGINT AS provider_id,
  visit_occurrence_id::BIGINT AS visit_occurrence_id,
  NULL::BIGINT AS visit_detail_id,
  procedure_source_value::VARCHAR AS procedure_source_value,
  procedure_source_concept_id::INTEGER AS procedure_source_concept_id,
  NULL::VARCHAR AS modifier_source_value
FROM stage.procedure_all
WHERE false) TO (
  getvariable('finalize_output_dir') || '/procedure/empty.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);
COPY (SELECT NULL::BIGINT AS procedure_occurrence_id, NULL::BIGINT AS batch_id,
             NULL::VARCHAR AS source_table, NULL::BIGINT AS event_row_id
      WHERE false) TO (
  getvariable('finalize_output_dir') || '/procedure_bridge/empty.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

CHECKPOINT;

-- >>> FINALIZE PROCEDURE CHUNK START

SELECT
  'Step 9b-chunk: write numbered cdm.procedure_occurrence chunk '
  || CAST(getvariable('resume_chunk_id') AS VARCHAR) AS status_message;

CREATE OR REPLACE TEMP TABLE resume_procedure_chunk_numbered AS
WITH chunk_plan AS (
  SELECT *
  FROM meta.resume_procedure_chunk_plan
  WHERE chunk_id = CAST(getvariable('resume_chunk_id') AS BIGINT)
)
SELECT
  cp.procedure_id_start - 1
    + ROW_NUMBER() OVER (
        ORDER BY
          p.person_id,
          p.procedure_date,
          COALESCE(p.procedure_datetime, TIMESTAMP '1900-01-01 00:00:00'),
          p.source_table,
          p.batch_id,
          p.event_row_id,
          p.procedure_concept_id
      ) AS procedure_occurrence_id,
  p.*
FROM stage.procedure_all p
JOIN chunk_plan cp
  ON FLOOR((p.person_id - 1) / CAST(getvariable('procedure_person_chunk_size') AS DOUBLE))::BIGINT = cp.chunk_id;

WITH chunk_plan AS (
  SELECT *
  FROM meta.resume_procedure_chunk_plan
  WHERE chunk_id = CAST(getvariable('resume_chunk_id') AS BIGINT)
),
chunk_stats AS (
  SELECT
    COUNT(*)::BIGINT AS row_count,
    MIN(procedure_occurrence_id)::BIGINT AS min_procedure_occurrence_id,
    MAX(procedure_occurrence_id)::BIGINT AS max_procedure_occurrence_id
  FROM resume_procedure_chunk_numbered
)
SELECT CASE
  WHEN s.row_count <> p.row_count
    OR s.min_procedure_occurrence_id <> p.procedure_id_start
    OR s.max_procedure_occurrence_id <> p.procedure_id_end
  THEN error('procedure_occurrence chunk validation failed: row count or ID range mismatch')
  ELSE 'Step 9b-chunk-validate: procedure_occurrence chunk row count and ID range match plan'
END AS status_message
FROM chunk_plan p
CROSS JOIN chunk_stats s;

COPY (
  SELECT
    procedure_occurrence_id::BIGINT AS procedure_occurrence_id,
    person_id::BIGINT AS person_id,
    procedure_concept_id::INTEGER AS procedure_concept_id,
    procedure_date,
    procedure_datetime,
    procedure_end_date,
    procedure_end_datetime,
    procedure_type_concept_id::INTEGER AS procedure_type_concept_id,
    modifier_concept_id::INTEGER AS modifier_concept_id,
    quantity::INTEGER AS quantity,
    NULL::BIGINT AS provider_id,
    visit_occurrence_id::BIGINT AS visit_occurrence_id,
    NULL::BIGINT AS visit_detail_id,
    procedure_source_value::VARCHAR AS procedure_source_value,
    procedure_source_concept_id::INTEGER AS procedure_source_concept_id,
    NULL::VARCHAR AS modifier_source_value
  FROM resume_procedure_chunk_numbered
) TO (
  getvariable('finalize_output_dir')
  || '/procedure/chunk_'
  || printf('%06d', CAST(getvariable('resume_chunk_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

COPY (
  SELECT procedure_occurrence_id, batch_id, source_table, event_row_id
  FROM resume_procedure_chunk_numbered
) TO (
  getvariable('finalize_output_dir')
  || '/procedure_bridge/chunk_'
  || printf('%06d', CAST(getvariable('resume_chunk_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

DROP TABLE IF EXISTS resume_procedure_chunk_numbered;
CHECKPOINT;

-- >>> FINALIZE PROCEDURE ASSEMBLE START

SELECT 'Step 9b-assemble: assemble cdm.procedure_occurrence from numbered chunks' AS status_message;

CREATE OR REPLACE TABLE cdm.procedure_occurrence AS
SELECT *
FROM read_parquet(getvariable('finalize_output_dir') || '/procedure/*.parquet', union_by_name = true);

CREATE OR REPLACE TABLE stage.procedure_id_bridge AS
SELECT *
FROM read_parquet(getvariable('finalize_output_dir') || '/procedure_bridge/*.parquet', union_by_name = true);

WITH expected AS (
  SELECT
    COALESCE(SUM(row_count), 0)::BIGINT AS row_count,
    MIN(procedure_id_start)::BIGINT AS min_procedure_occurrence_id,
    MAX(procedure_id_end)::BIGINT AS max_procedure_occurrence_id
  FROM meta.resume_procedure_chunk_plan
),
actual AS (
  SELECT
    (SELECT COUNT(*)::BIGINT FROM cdm.procedure_occurrence) AS row_count,
    (SELECT COUNT(*)::BIGINT FROM stage.procedure_id_bridge) AS bridge_row_count,
    (SELECT MIN(procedure_occurrence_id)::BIGINT FROM cdm.procedure_occurrence) AS min_procedure_occurrence_id,
    (SELECT MAX(procedure_occurrence_id)::BIGINT FROM cdm.procedure_occurrence) AS max_procedure_occurrence_id
)
SELECT CASE
  WHEN a.row_count <> e.row_count
    OR a.bridge_row_count <> e.row_count
    OR (e.row_count > 0 AND (
         a.min_procedure_occurrence_id <> e.min_procedure_occurrence_id
      OR a.max_procedure_occurrence_id <> e.max_procedure_occurrence_id
    ))
  THEN error('procedure_occurrence assemble validation failed: final row count, bridge count, or ID range mismatch')
  ELSE 'Step 9b-assemble-validate: procedure_occurrence final counts and ID range match plan'
END AS status_message
FROM expected e
CROSS JOIN actual a;

DROP VIEW IF EXISTS stage.procedure_all;
DROP TABLE IF EXISTS meta.resume_procedure_chunk_plan;
CHECKPOINT;

-- >>> FINALIZE MEASUREMENT PLAN START

-- Finalize sub-phase status: measurement is the largest final table in the
-- build, so it must be planned and processed in deterministic chunks to avoid
-- the OOM failure we observed when it was numbered monolithically.
SELECT 'Step 9c-plan: plan chunked cdm.measurement finalize' AS status_message;

DROP TABLE IF EXISTS meta.resume_measurement_chunk_plan;
DROP TABLE IF EXISTS meta.resume_measurement_bridge_sources;
DROP TABLE IF EXISTS cdm.measurement;
DROP TABLE IF EXISTS stage.measurement_id_bridge;
DROP VIEW IF EXISTS stage.measurement_all;

CREATE OR REPLACE VIEW stage.measurement_all AS
SELECT *
FROM read_parquet(getvariable('batch_output_dir') || '/measurement/*/*.parquet', union_by_name = true)
WHERE measurement_allowed(measurement_concept_id, value_as_number, value_as_concept_id,
                          value_source_value, unit_concept_id);

CREATE OR REPLACE TABLE meta.resume_measurement_bridge_sources AS
SELECT *
FROM (VALUES ('tumor_properties'), ('tumor'), ('genomic')) AS t(source_table);

CREATE OR REPLACE TABLE meta.resume_measurement_chunk_plan AS
WITH source_priority AS (
  SELECT * FROM (
    VALUES
      ('lab_result', 1),
      ('vitals_signs', 2),
      ('procedure', 3),
      ('diagnosis', 4),
      ('tumor_properties', 5),
      ('tumor', 6),
      ('genomic', 7)
  ) AS t(source_table, source_priority)
),
chunk_counts AS (
  SELECT
    m.source_table,
    sp.source_priority,
    FLOOR((m.person_id - 1) / CAST(getvariable('measurement_person_chunk_size') AS DOUBLE))::BIGINT AS chunk_id,
    MIN(m.person_id) AS min_person_id,
    MAX(m.person_id) AS max_person_id,
    COUNT(*)::BIGINT AS row_count
  FROM stage.measurement_all m
  JOIN source_priority sp
    ON m.source_table = sp.source_table
  GROUP BY 1, 2, 3
),
ordered AS (
  SELECT
    source_table,
    source_priority,
    chunk_id,
    min_person_id,
    max_person_id,
    row_count,
    COALESCE(
      SUM(row_count) OVER (
        ORDER BY source_priority, chunk_id
        ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
      ),
      0
    ) + 1 AS measurement_id_start,
    SUM(row_count) OVER (
      ORDER BY source_priority, chunk_id
      ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS measurement_id_end
  FROM chunk_counts
)
SELECT *
FROM ordered
ORDER BY source_priority, chunk_id;

WITH checked AS (
  SELECT
    row_count,
    measurement_id_start,
    measurement_id_end,
    LAG(measurement_id_end) OVER (ORDER BY source_priority, chunk_id) AS previous_measurement_id_end
  FROM meta.resume_measurement_chunk_plan
)
SELECT CASE
  WHEN EXISTS (
    SELECT 1
    FROM checked
    WHERE row_count <> measurement_id_end - measurement_id_start + 1
       OR measurement_id_start <> COALESCE(previous_measurement_id_end, 0) + 1
  )
  THEN error('measurement chunk plan validation failed: non-contiguous or mis-sized ID range')
  ELSE 'Step 9c-plan-validate: measurement chunk ID ranges are contiguous'
END AS status_message;

CREATE OR REPLACE TABLE cdm.measurement AS
SELECT
  NULL::BIGINT AS measurement_id,
  NULL::BIGINT AS person_id,
  NULL::INTEGER AS measurement_concept_id,
  NULL::DATE AS measurement_date,
  NULL::TIMESTAMP AS measurement_datetime,
  NULL::VARCHAR AS measurement_time,
  NULL::INTEGER AS measurement_type_concept_id,
  NULL::INTEGER AS operator_concept_id,
  NULL::DOUBLE AS value_as_number,
  NULL::INTEGER AS value_as_concept_id,
  NULL::INTEGER AS unit_concept_id,
  NULL::DOUBLE AS range_low,
  NULL::DOUBLE AS range_high,
  NULL::BIGINT AS provider_id,
  NULL::BIGINT AS visit_occurrence_id,
  NULL::BIGINT AS visit_detail_id,
  NULL::VARCHAR AS measurement_source_value,
  NULL::INTEGER AS measurement_source_concept_id,
  NULL::VARCHAR AS unit_source_value,
  NULL::INTEGER AS unit_source_concept_id,
  NULL::VARCHAR AS value_source_value,
  NULL::BIGINT AS measurement_event_id,
  NULL::INTEGER AS meas_event_field_concept_id
WHERE 1 = 0;

CREATE OR REPLACE TABLE stage.measurement_id_bridge AS
SELECT
  NULL::BIGINT AS measurement_id,
  NULL::BIGINT AS batch_id,
  NULL::VARCHAR AS source_table,
  NULL::BIGINT AS event_row_id
WHERE 1 = 0;

-- Keep both assemble globs valid even when this domain has no chunks.
COPY (SELECT * FROM cdm.measurement) TO (
  getvariable('finalize_output_dir') || '/measurement/empty.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);
COPY (SELECT * FROM stage.measurement_id_bridge) TO (
  getvariable('finalize_output_dir') || '/measurement_bridge/empty.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

CHECKPOINT;

-- >>> FINALIZE MEASUREMENT CHUNK START

SELECT
  'Step 9c-chunk: finalize cdm.measurement chunk '
  || CAST(getvariable('resume_chunk_id') AS VARCHAR)
  || ' for source_table='
  || getvariable('resume_source_table') AS status_message;

CREATE OR REPLACE TEMP TABLE resume_measurement_chunk_numbered AS
WITH chunk_plan AS (
  SELECT *
  FROM meta.resume_measurement_chunk_plan
  WHERE source_table = getvariable('resume_source_table')
    AND chunk_id = CAST(getvariable('resume_chunk_id') AS BIGINT)
)
SELECT
  cp.measurement_id_start - 1
    + ROW_NUMBER() OVER (
        ORDER BY
          m.person_id,
          m.measurement_date,
          COALESCE(m.measurement_datetime, TIMESTAMP '1900-01-01 00:00:00'),
          m.batch_id,
          m.event_row_id,
          m.measurement_source_value,
          m.measurement_concept_id
      ) AS measurement_id,
  m.*
FROM read_parquet(
  getvariable('batch_output_dir')
  || '/measurement/'
  || getvariable('resume_source_table')
  || '/*.parquet',
  union_by_name = true
) m
JOIN chunk_plan cp
  ON m.source_table = cp.source_table
 AND FLOOR((m.person_id - 1) / CAST(getvariable('measurement_person_chunk_size') AS DOUBLE))::BIGINT = cp.chunk_id
WHERE measurement_allowed(m.measurement_concept_id, m.value_as_number, m.value_as_concept_id,
                          m.value_source_value, m.unit_concept_id);

WITH chunk_plan AS (
  SELECT *
  FROM meta.resume_measurement_chunk_plan
  WHERE source_table = getvariable('resume_source_table')
    AND chunk_id = CAST(getvariable('resume_chunk_id') AS BIGINT)
),
chunk_stats AS (
  SELECT
    COUNT(*)::BIGINT AS row_count,
    MIN(measurement_id)::BIGINT AS min_measurement_id,
    MAX(measurement_id)::BIGINT AS max_measurement_id
  FROM resume_measurement_chunk_numbered
)
SELECT CASE
  WHEN s.row_count <> p.row_count
    OR s.min_measurement_id <> p.measurement_id_start
    OR s.max_measurement_id <> p.measurement_id_end
  THEN error('measurement chunk validation failed: row count or ID range mismatch')
  ELSE 'Step 9c-chunk-validate: measurement chunk row count and ID range match plan'
END AS status_message
FROM chunk_plan p
CROSS JOIN chunk_stats s;

COPY (
  SELECT
    measurement_id::BIGINT AS measurement_id,
    person_id::BIGINT AS person_id,
    measurement_concept_id::INTEGER AS measurement_concept_id,
    measurement_date,
    measurement_datetime,
    NULL::VARCHAR AS measurement_time,
    measurement_type_concept_id::INTEGER AS measurement_type_concept_id,
    operator_concept_id::INTEGER AS operator_concept_id,
    value_as_number,
    value_as_concept_id::INTEGER AS value_as_concept_id,
    unit_concept_id::INTEGER AS unit_concept_id,
    range_low,
    range_high,
    NULL::BIGINT AS provider_id,
    visit_occurrence_id::BIGINT AS visit_occurrence_id,
    NULL::BIGINT AS visit_detail_id,
    measurement_source_value::VARCHAR AS measurement_source_value,
    measurement_source_concept_id::INTEGER AS measurement_source_concept_id,
    unit_source_value::VARCHAR AS unit_source_value,
    unit_source_concept_id::INTEGER AS unit_source_concept_id,
    value_source_value::VARCHAR AS value_source_value,
    NULL::BIGINT AS measurement_event_id,
    NULL::INTEGER AS meas_event_field_concept_id
  FROM resume_measurement_chunk_numbered
) TO (
  getvariable('finalize_output_dir')
  || '/measurement/'
  || getvariable('resume_source_table')
  || '_chunk_'
  || printf('%06d', CAST(getvariable('resume_chunk_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

COPY (
  SELECT
    c.measurement_id,
    c.batch_id,
    c.source_table,
    c.event_row_id
  FROM resume_measurement_chunk_numbered c
  JOIN meta.resume_measurement_bridge_sources b
    ON c.source_table = b.source_table
) TO (
  getvariable('finalize_output_dir')
  || '/measurement_bridge/'
  || getvariable('resume_source_table')
  || '_chunk_'
  || printf('%06d', CAST(getvariable('resume_chunk_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

DROP TABLE IF EXISTS resume_measurement_chunk_numbered;
CHECKPOINT;

-- >>> FINALIZE MEASUREMENT CLEANUP START

SELECT 'Step 9c-assemble: assemble cdm.measurement from numbered chunks' AS status_message;

CREATE OR REPLACE TABLE cdm.measurement AS
SELECT *
FROM read_parquet(getvariable('finalize_output_dir') || '/measurement/*.parquet', union_by_name = true);

CREATE OR REPLACE TABLE stage.measurement_id_bridge AS
SELECT *
FROM read_parquet(getvariable('finalize_output_dir') || '/measurement_bridge/*.parquet', union_by_name = true);

WITH expected AS (
  SELECT
    COALESCE(SUM(row_count), 0)::BIGINT AS row_count,
    MIN(measurement_id_start)::BIGINT AS min_measurement_id,
    MAX(measurement_id_end)::BIGINT AS max_measurement_id
  FROM meta.resume_measurement_chunk_plan
),
expected_bridge AS (
  SELECT COALESCE(SUM(p.row_count), 0)::BIGINT AS bridge_row_count
  FROM meta.resume_measurement_chunk_plan p
  JOIN meta.resume_measurement_bridge_sources b
    ON p.source_table = b.source_table
),
actual AS (
  SELECT
    (SELECT COUNT(*)::BIGINT FROM cdm.measurement) AS row_count,
    (SELECT COUNT(*)::BIGINT FROM stage.measurement_id_bridge) AS bridge_row_count,
    (SELECT MIN(measurement_id)::BIGINT FROM cdm.measurement) AS min_measurement_id,
    (SELECT MAX(measurement_id)::BIGINT FROM cdm.measurement) AS max_measurement_id
)
SELECT CASE
  WHEN a.row_count <> e.row_count
    OR a.bridge_row_count <> COALESCE(eb.bridge_row_count, 0)
    OR (e.row_count > 0 AND (
         a.min_measurement_id <> e.min_measurement_id
      OR a.max_measurement_id <> e.max_measurement_id
    ))
  THEN error('measurement assemble validation failed: final row count, bridge count, or ID range mismatch')
  ELSE 'Step 9c-assemble-validate: measurement final counts and ID range match plan'
END AS status_message
FROM expected e
CROSS JOIN expected_bridge eb
CROSS JOIN actual a;

DROP VIEW IF EXISTS stage.measurement_all;
DROP TABLE IF EXISTS meta.resume_measurement_chunk_plan;
DROP TABLE IF EXISTS meta.resume_measurement_bridge_sources;
CHECKPOINT;

-- >>> FINALIZE DRUG PLAN START

SELECT 'Step 9d-plan: plan chunked cdm.drug_exposure finalize' AS status_message;

DROP TABLE IF EXISTS meta.resume_drug_chunk_plan;
DROP TABLE IF EXISTS meta.resume_drug_bridge_sources;
DROP TABLE IF EXISTS cdm.drug_exposure;
DROP TABLE IF EXISTS stage.drug_id_bridge;
DROP VIEW IF EXISTS stage.drug_all;

CREATE OR REPLACE VIEW stage.drug_all AS
SELECT *
FROM read_parquet(getvariable('batch_output_dir') || '/drug/*/*.parquet', union_by_name = true)
WHERE NOT getvariable('rule_04_enabled') OR COALESCE(drug_concept_id, 0) <> 0;

CREATE OR REPLACE TABLE meta.resume_drug_bridge_sources AS
SELECT *
FROM (VALUES ('oncology_treatment')) AS t(source_table);

CREATE OR REPLACE TABLE meta.resume_drug_chunk_plan AS
WITH source_priority AS (
  SELECT * FROM (
    VALUES
      ('medication_drug', 1),
      ('medication_ingredient', 2),
      ('procedure', 3),
      ('oncology_treatment', 4)
  ) AS t(source_table, source_priority)
),
chunk_counts AS (
  SELECT
    d.source_table,
    sp.source_priority,
    FLOOR((d.person_id - 1) / CAST(getvariable('drug_person_chunk_size') AS DOUBLE))::BIGINT AS chunk_id,
    MIN(d.person_id) AS min_person_id,
    MAX(d.person_id) AS max_person_id,
    COUNT(*)::BIGINT AS row_count
  FROM stage.drug_all d
  JOIN source_priority sp
    ON d.source_table = sp.source_table
  GROUP BY 1, 2, 3
),
ordered AS (
  SELECT
    source_table,
    source_priority,
    chunk_id,
    min_person_id,
    max_person_id,
    row_count,
    COALESCE(
      SUM(row_count) OVER (
        ORDER BY source_priority, chunk_id
        ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
      ),
      0
    ) + 1 AS drug_id_start,
    SUM(row_count) OVER (
      ORDER BY source_priority, chunk_id
      ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS drug_id_end
  FROM chunk_counts
)
SELECT *
FROM ordered
ORDER BY source_priority, chunk_id;

WITH checked AS (
  SELECT
    row_count,
    drug_id_start,
    drug_id_end,
    LAG(drug_id_end) OVER (ORDER BY source_priority, chunk_id) AS previous_drug_id_end
  FROM meta.resume_drug_chunk_plan
)
SELECT CASE
  WHEN EXISTS (
    SELECT 1
    FROM checked
    WHERE row_count <> drug_id_end - drug_id_start + 1
       OR drug_id_start <> COALESCE(previous_drug_id_end, 0) + 1
  )
  THEN error('drug_exposure chunk plan validation failed: non-contiguous or mis-sized ID range')
  ELSE 'Step 9d-plan-validate: drug_exposure chunk ID ranges are contiguous'
END AS status_message;

CREATE OR REPLACE TABLE cdm.drug_exposure AS
SELECT
  NULL::BIGINT AS drug_exposure_id,
  NULL::BIGINT AS person_id,
  NULL::INTEGER AS drug_concept_id,
  NULL::DATE AS drug_exposure_start_date,
  NULL::TIMESTAMP AS drug_exposure_start_datetime,
  NULL::DATE AS drug_exposure_end_date,
  NULL::TIMESTAMP AS drug_exposure_end_datetime,
  NULL::DATE AS verbatim_end_date,
  NULL::INTEGER AS drug_type_concept_id,
  NULL::VARCHAR AS stop_reason,
  NULL::INTEGER AS refills,
  NULL::DOUBLE AS quantity,
  NULL::INTEGER AS days_supply,
  NULL::VARCHAR AS sig,
  NULL::INTEGER AS route_concept_id,
  NULL::VARCHAR AS lot_number,
  NULL::BIGINT AS provider_id,
  NULL::BIGINT AS visit_occurrence_id,
  NULL::BIGINT AS visit_detail_id,
  NULL::VARCHAR AS drug_source_value,
  NULL::INTEGER AS drug_source_concept_id,
  NULL::VARCHAR AS route_source_value,
  NULL::VARCHAR AS dose_unit_source_value
WHERE 1 = 0;

CREATE OR REPLACE TABLE stage.drug_id_bridge AS
SELECT
  NULL::BIGINT AS drug_exposure_id,
  NULL::BIGINT AS batch_id,
  NULL::VARCHAR AS source_table,
  NULL::BIGINT AS event_row_id
WHERE 1 = 0;

-- Keep both assemble globs valid even when this domain has no chunks.
COPY (SELECT * FROM cdm.drug_exposure) TO (
  getvariable('finalize_output_dir') || '/drug/empty.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);
COPY (SELECT * FROM stage.drug_id_bridge) TO (
  getvariable('finalize_output_dir') || '/drug_bridge/empty.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

CHECKPOINT;

-- >>> FINALIZE DRUG CHUNK START

SELECT
  'Step 9d-chunk: finalize cdm.drug_exposure chunk '
  || CAST(getvariable('resume_chunk_id') AS VARCHAR)
  || ' for source_table='
  || getvariable('resume_source_table') AS status_message;

CREATE OR REPLACE TEMP TABLE resume_drug_chunk_numbered AS
WITH chunk_plan AS (
  SELECT *
  FROM meta.resume_drug_chunk_plan
  WHERE source_table = getvariable('resume_source_table')
    AND chunk_id = CAST(getvariable('resume_chunk_id') AS BIGINT)
)
SELECT
  cp.drug_id_start - 1
    + ROW_NUMBER() OVER (
        ORDER BY
          d.person_id,
          d.drug_exposure_start_date,
          COALESCE(d.drug_exposure_start_datetime, TIMESTAMP '1900-01-01 00:00:00'),
          d.batch_id,
          d.event_row_id,
          d.drug_source_value,
          d.drug_concept_id
      ) AS drug_exposure_id,
  d.*
FROM read_parquet(
  getvariable('batch_output_dir')
  || '/drug/'
  || getvariable('resume_source_table')
  || '/*.parquet',
  union_by_name = true
) d
JOIN chunk_plan cp
  ON d.source_table = cp.source_table
 AND FLOOR((d.person_id - 1) / CAST(getvariable('drug_person_chunk_size') AS DOUBLE))::BIGINT = cp.chunk_id
WHERE NOT getvariable('rule_04_enabled') OR COALESCE(d.drug_concept_id, 0) <> 0;

WITH chunk_plan AS (
  SELECT *
  FROM meta.resume_drug_chunk_plan
  WHERE source_table = getvariable('resume_source_table')
    AND chunk_id = CAST(getvariable('resume_chunk_id') AS BIGINT)
),
chunk_stats AS (
  SELECT
    COUNT(*)::BIGINT AS row_count,
    MIN(drug_exposure_id)::BIGINT AS min_drug_exposure_id,
    MAX(drug_exposure_id)::BIGINT AS max_drug_exposure_id
  FROM resume_drug_chunk_numbered
)
SELECT CASE
  WHEN s.row_count <> p.row_count
    OR s.min_drug_exposure_id <> p.drug_id_start
    OR s.max_drug_exposure_id <> p.drug_id_end
  THEN error('drug_exposure chunk validation failed: row count or ID range mismatch')
  ELSE 'Step 9d-chunk-validate: drug_exposure chunk row count and ID range match plan'
END AS status_message
FROM chunk_plan p
CROSS JOIN chunk_stats s;

COPY (
  SELECT
    drug_exposure_id::BIGINT AS drug_exposure_id,
    person_id::BIGINT AS person_id,
    drug_concept_id::INTEGER AS drug_concept_id,
    drug_exposure_start_date,
    drug_exposure_start_datetime,
    drug_exposure_end_date,
    drug_exposure_end_datetime,
    verbatim_end_date,
    drug_type_concept_id::INTEGER AS drug_type_concept_id,
    stop_reason::VARCHAR AS stop_reason,
    refills::INTEGER AS refills,
    quantity,
    days_supply::INTEGER AS days_supply,
    sig::VARCHAR AS sig,
    route_concept_id::INTEGER AS route_concept_id,
    lot_number::VARCHAR AS lot_number,
    NULL::BIGINT AS provider_id,
    visit_occurrence_id::BIGINT AS visit_occurrence_id,
    NULL::BIGINT AS visit_detail_id,
    drug_source_value::VARCHAR AS drug_source_value,
    drug_source_concept_id::INTEGER AS drug_source_concept_id,
    route_source_value::VARCHAR AS route_source_value,
    dose_unit_source_value::VARCHAR AS dose_unit_source_value
  FROM resume_drug_chunk_numbered
) TO (
  getvariable('finalize_output_dir')
  || '/drug/'
  || getvariable('resume_source_table')
  || '_chunk_'
  || printf('%06d', CAST(getvariable('resume_chunk_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

COPY (
  SELECT
    c.drug_exposure_id,
    c.batch_id,
    c.source_table,
    c.event_row_id
  FROM resume_drug_chunk_numbered c
  JOIN meta.resume_drug_bridge_sources b
    ON c.source_table = b.source_table
) TO (
  getvariable('finalize_output_dir')
  || '/drug_bridge/'
  || getvariable('resume_source_table')
  || '_chunk_'
  || printf('%06d', CAST(getvariable('resume_chunk_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

DROP TABLE IF EXISTS resume_drug_chunk_numbered;
CHECKPOINT;

-- >>> FINALIZE DRUG CLEANUP START

SELECT 'Step 9d-assemble: assemble cdm.drug_exposure from numbered chunks' AS status_message;

CREATE OR REPLACE TABLE cdm.drug_exposure AS
SELECT *
FROM read_parquet(getvariable('finalize_output_dir') || '/drug/*.parquet', union_by_name = true);

CREATE OR REPLACE TABLE stage.drug_id_bridge AS
SELECT *
FROM read_parquet(getvariable('finalize_output_dir') || '/drug_bridge/*.parquet', union_by_name = true);

WITH expected AS (
  SELECT
    COALESCE(SUM(row_count), 0)::BIGINT AS row_count,
    MIN(drug_id_start)::BIGINT AS min_drug_exposure_id,
    MAX(drug_id_end)::BIGINT AS max_drug_exposure_id
  FROM meta.resume_drug_chunk_plan
),
expected_bridge AS (
  SELECT COALESCE(SUM(p.row_count), 0)::BIGINT AS bridge_row_count
  FROM meta.resume_drug_chunk_plan p
  JOIN meta.resume_drug_bridge_sources b
    ON p.source_table = b.source_table
),
actual AS (
  SELECT
    (SELECT COUNT(*)::BIGINT FROM cdm.drug_exposure) AS row_count,
    (SELECT COUNT(*)::BIGINT FROM stage.drug_id_bridge) AS bridge_row_count,
    (SELECT MIN(drug_exposure_id)::BIGINT FROM cdm.drug_exposure) AS min_drug_exposure_id,
    (SELECT MAX(drug_exposure_id)::BIGINT FROM cdm.drug_exposure) AS max_drug_exposure_id
)
SELECT CASE
  WHEN a.row_count <> e.row_count
    OR a.bridge_row_count <> COALESCE(eb.bridge_row_count, 0)
    OR (e.row_count > 0 AND (
         a.min_drug_exposure_id <> e.min_drug_exposure_id
      OR a.max_drug_exposure_id <> e.max_drug_exposure_id
    ))
  THEN error('drug_exposure assemble validation failed: final row count, bridge count, or ID range mismatch')
  ELSE 'Step 9d-assemble-validate: drug_exposure final counts and ID range match plan'
END AS status_message
FROM expected e
CROSS JOIN expected_bridge eb
CROSS JOIN actual a;

DROP VIEW IF EXISTS stage.drug_all;
DROP TABLE IF EXISTS meta.resume_drug_chunk_plan;
DROP TABLE IF EXISTS meta.resume_drug_bridge_sources;
CHECKPOINT;

-- >>> FINALIZE DEVICE START

SELECT 'Step 9e: finalize cdm.device_exposure' AS status_message;

-- Device exposure is expected to remain small in this build, so it does not
-- use the chunked finalize path required by the larger domains above.
DROP TABLE IF EXISTS cdm.device_exposure;
DROP VIEW IF EXISTS stage.device_all;

CREATE OR REPLACE VIEW stage.device_all AS
SELECT *
FROM read_parquet(getvariable('batch_output_dir') || '/device/*.parquet', union_by_name = true)
WHERE NOT getvariable('rule_04_enabled') OR COALESCE(device_concept_id, 0) <> 0;

CREATE OR REPLACE TABLE cdm.device_exposure AS
SELECT
  ROW_NUMBER() OVER (
    ORDER BY
      person_id,
      device_exposure_start_date,
      COALESCE(device_exposure_start_datetime, TIMESTAMP '1900-01-01 00:00:00'),
      batch_id,
      event_row_id,
      device_source_value,
      device_concept_id
  )::BIGINT AS device_exposure_id,
  person_id::BIGINT AS person_id,
  device_concept_id::INTEGER AS device_concept_id,
  device_exposure_start_date,
  device_exposure_start_datetime,
  device_exposure_end_date,
  device_exposure_end_datetime,
  device_type_concept_id::INTEGER AS device_type_concept_id,
  unique_device_id::VARCHAR AS unique_device_id,
  quantity::INTEGER AS quantity,
  NULL::BIGINT AS provider_id,
  visit_occurrence_id::BIGINT AS visit_occurrence_id,
  NULL::BIGINT AS visit_detail_id,
  device_source_value::VARCHAR AS device_source_value,
  device_source_concept_id::INTEGER AS device_source_concept_id
FROM stage.device_all;

DROP VIEW IF EXISTS stage.device_all;
CHECKPOINT;

-- >>> FINALIZE OBSERVATION PLAN START

SELECT 'Step 9f-plan: plan chunked cdm.observation finalize' AS status_message;

DROP TABLE IF EXISTS meta.resume_observation_chunk_plan;
DROP TABLE IF EXISTS meta.resume_observation_bridge_sources;
DROP TABLE IF EXISTS cdm.observation;
DROP TABLE IF EXISTS stage.observation_id_bridge;
DROP VIEW IF EXISTS stage.observation_all;

CREATE OR REPLACE VIEW stage.observation_all AS
SELECT *
FROM read_parquet(getvariable('batch_output_dir') || '/observation/*/*.parquet', union_by_name = true)
WHERE NOT getvariable('rule_04_enabled') OR COALESCE(observation_concept_id, 0) <> 0;

CREATE OR REPLACE TABLE meta.resume_observation_bridge_sources AS
SELECT *
FROM (VALUES ('oncology_treatment'), ('genomic')) AS t(source_table);

CREATE OR REPLACE TABLE meta.resume_observation_chunk_plan AS
WITH source_priority AS (
  SELECT * FROM (
    VALUES
      ('diagnosis', 1),
      ('procedure', 2),
      ('oncology_treatment', 3),
      ('genomic', 4),
      ('lab_result', 5)
  ) AS t(source_table, source_priority)
),
chunk_counts AS (
  SELECT
    o.source_table,
    sp.source_priority,
    FLOOR((o.person_id - 1) / CAST(getvariable('observation_person_chunk_size') AS DOUBLE))::BIGINT AS chunk_id,
    MIN(o.person_id) AS min_person_id,
    MAX(o.person_id) AS max_person_id,
    COUNT(*)::BIGINT AS row_count
  FROM stage.observation_all o
  JOIN source_priority sp
    ON o.source_table = sp.source_table
  GROUP BY 1, 2, 3
),
ordered AS (
  SELECT
    source_table,
    source_priority,
    chunk_id,
    min_person_id,
    max_person_id,
    row_count,
    COALESCE(
      SUM(row_count) OVER (
        ORDER BY source_priority, chunk_id
        ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
      ),
      0
    ) + 1 AS observation_id_start,
    SUM(row_count) OVER (
      ORDER BY source_priority, chunk_id
      ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS observation_id_end
  FROM chunk_counts
)
SELECT *
FROM ordered
ORDER BY source_priority, chunk_id;

WITH checked AS (
  SELECT
    row_count,
    observation_id_start,
    observation_id_end,
    LAG(observation_id_end) OVER (ORDER BY source_priority, chunk_id) AS previous_observation_id_end
  FROM meta.resume_observation_chunk_plan
)
SELECT CASE
  WHEN EXISTS (
    SELECT 1
    FROM checked
    WHERE row_count <> observation_id_end - observation_id_start + 1
       OR observation_id_start <> COALESCE(previous_observation_id_end, 0) + 1
  )
  THEN error('observation chunk plan validation failed: non-contiguous or mis-sized ID range')
  ELSE 'Step 9f-plan-validate: observation chunk ID ranges are contiguous'
END AS status_message;

CREATE OR REPLACE TABLE cdm.observation AS
SELECT
  NULL::BIGINT AS observation_id,
  NULL::BIGINT AS person_id,
  NULL::INTEGER AS observation_concept_id,
  NULL::DATE AS observation_date,
  NULL::TIMESTAMP AS observation_datetime,
  NULL::INTEGER AS observation_type_concept_id,
  NULL::DOUBLE AS value_as_number,
  NULL::VARCHAR AS value_as_string,
  NULL::INTEGER AS value_as_concept_id,
  NULL::INTEGER AS qualifier_concept_id,
  NULL::INTEGER AS unit_concept_id,
  NULL::BIGINT AS provider_id,
  NULL::BIGINT AS visit_occurrence_id,
  NULL::BIGINT AS visit_detail_id,
  NULL::VARCHAR AS observation_source_value,
  NULL::INTEGER AS observation_source_concept_id,
  NULL::VARCHAR AS unit_source_value,
  NULL::VARCHAR AS qualifier_source_value,
  NULL::VARCHAR AS value_source_value,
  NULL::BIGINT AS observation_event_id,
  NULL::INTEGER AS obs_event_field_concept_id
WHERE 1 = 0;

CREATE OR REPLACE TABLE stage.observation_id_bridge AS
SELECT
  NULL::BIGINT AS observation_id,
  NULL::BIGINT AS batch_id,
  NULL::VARCHAR AS source_table,
  NULL::BIGINT AS event_row_id
WHERE 1 = 0;

-- Keep both assemble globs valid even when this domain has no chunks.
COPY (SELECT * FROM cdm.observation) TO (
  getvariable('finalize_output_dir') || '/observation/empty.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);
COPY (SELECT * FROM stage.observation_id_bridge) TO (
  getvariable('finalize_output_dir') || '/observation_bridge/empty.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

CHECKPOINT;

-- >>> FINALIZE OBSERVATION CHUNK START

SELECT
  'Step 9f-chunk: finalize cdm.observation chunk '
  || CAST(getvariable('resume_chunk_id') AS VARCHAR)
  || ' for source_table='
  || getvariable('resume_source_table') AS status_message;

CREATE OR REPLACE TEMP TABLE resume_observation_chunk_numbered AS
WITH chunk_plan AS (
  SELECT *
  FROM meta.resume_observation_chunk_plan
  WHERE source_table = getvariable('resume_source_table')
    AND chunk_id = CAST(getvariable('resume_chunk_id') AS BIGINT)
)
SELECT
  cp.observation_id_start - 1
    + ROW_NUMBER() OVER (
        ORDER BY
          o.person_id,
          o.observation_date,
          COALESCE(o.observation_datetime, TIMESTAMP '1900-01-01 00:00:00'),
          o.batch_id,
          o.event_row_id,
          o.observation_source_value,
          o.observation_concept_id
      ) AS observation_id,
  o.*
FROM read_parquet(
  getvariable('batch_output_dir')
  || '/observation/'
  || getvariable('resume_source_table')
  || '/*.parquet',
  union_by_name = true
) o
JOIN chunk_plan cp
  ON o.source_table = cp.source_table
 AND FLOOR((o.person_id - 1) / CAST(getvariable('observation_person_chunk_size') AS DOUBLE))::BIGINT = cp.chunk_id
WHERE NOT getvariable('rule_04_enabled') OR COALESCE(o.observation_concept_id, 0) <> 0;

WITH chunk_plan AS (
  SELECT *
  FROM meta.resume_observation_chunk_plan
  WHERE source_table = getvariable('resume_source_table')
    AND chunk_id = CAST(getvariable('resume_chunk_id') AS BIGINT)
),
chunk_stats AS (
  SELECT
    COUNT(*)::BIGINT AS row_count,
    MIN(observation_id)::BIGINT AS min_observation_id,
    MAX(observation_id)::BIGINT AS max_observation_id
  FROM resume_observation_chunk_numbered
)
SELECT CASE
  WHEN s.row_count <> p.row_count
    OR s.min_observation_id <> p.observation_id_start
    OR s.max_observation_id <> p.observation_id_end
  THEN error('observation chunk validation failed: row count or ID range mismatch')
  ELSE 'Step 9f-chunk-validate: observation chunk row count and ID range match plan'
END AS status_message
FROM chunk_plan p
CROSS JOIN chunk_stats s;

COPY (
  SELECT
    observation_id::BIGINT AS observation_id,
    person_id::BIGINT AS person_id,
    observation_concept_id::INTEGER AS observation_concept_id,
    observation_date,
    observation_datetime,
    observation_type_concept_id::INTEGER AS observation_type_concept_id,
    value_as_number,
    value_as_string::VARCHAR AS value_as_string,
    value_as_concept_id::INTEGER AS value_as_concept_id,
    qualifier_concept_id::INTEGER AS qualifier_concept_id,
    unit_concept_id::INTEGER AS unit_concept_id,
    NULL::BIGINT AS provider_id,
    visit_occurrence_id::BIGINT AS visit_occurrence_id,
    NULL::BIGINT AS visit_detail_id,
    observation_source_value::VARCHAR AS observation_source_value,
    observation_source_concept_id::INTEGER AS observation_source_concept_id,
    unit_source_value::VARCHAR AS unit_source_value,
    qualifier_source_value::VARCHAR AS qualifier_source_value,
    value_source_value::VARCHAR AS value_source_value,
    NULL::BIGINT AS observation_event_id,
    NULL::INTEGER AS obs_event_field_concept_id
  FROM resume_observation_chunk_numbered
) TO (
  getvariable('finalize_output_dir')
  || '/observation/'
  || getvariable('resume_source_table')
  || '_chunk_'
  || printf('%06d', CAST(getvariable('resume_chunk_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

COPY (
  SELECT
    c.observation_id,
    c.batch_id,
    c.source_table,
    c.event_row_id
  FROM resume_observation_chunk_numbered c
  JOIN meta.resume_observation_bridge_sources b
    ON c.source_table = b.source_table
) TO (
  getvariable('finalize_output_dir')
  || '/observation_bridge/'
  || getvariable('resume_source_table')
  || '_chunk_'
  || printf('%06d', CAST(getvariable('resume_chunk_id') AS BIGINT))
  || '.parquet'
) (FORMAT PARQUET, COMPRESSION ZSTD);

DROP TABLE IF EXISTS resume_observation_chunk_numbered;
CHECKPOINT;

-- >>> FINALIZE OBSERVATION CLEANUP START

SELECT 'Step 9f-assemble: assemble cdm.observation from numbered chunks' AS status_message;

CREATE OR REPLACE TABLE cdm.observation AS
SELECT *
FROM read_parquet(getvariable('finalize_output_dir') || '/observation/*.parquet', union_by_name = true);

CREATE OR REPLACE TABLE stage.observation_id_bridge AS
SELECT *
FROM read_parquet(getvariable('finalize_output_dir') || '/observation_bridge/*.parquet', union_by_name = true);

WITH expected AS (
  SELECT
    COALESCE(SUM(row_count), 0)::BIGINT AS row_count,
    MIN(observation_id_start)::BIGINT AS min_observation_id,
    MAX(observation_id_end)::BIGINT AS max_observation_id
  FROM meta.resume_observation_chunk_plan
),
expected_bridge AS (
  SELECT COALESCE(SUM(p.row_count), 0)::BIGINT AS bridge_row_count
  FROM meta.resume_observation_chunk_plan p
  JOIN meta.resume_observation_bridge_sources b
    ON p.source_table = b.source_table
),
actual AS (
  SELECT
    (SELECT COUNT(*)::BIGINT FROM cdm.observation) AS row_count,
    (SELECT COUNT(*)::BIGINT FROM stage.observation_id_bridge) AS bridge_row_count,
    (SELECT MIN(observation_id)::BIGINT FROM cdm.observation) AS min_observation_id,
    (SELECT MAX(observation_id)::BIGINT FROM cdm.observation) AS max_observation_id
)
SELECT CASE
  WHEN a.row_count <> e.row_count
    OR a.bridge_row_count <> COALESCE(eb.bridge_row_count, 0)
    OR (e.row_count > 0 AND (
         a.min_observation_id <> e.min_observation_id
      OR a.max_observation_id <> e.max_observation_id
    ))
  THEN error('observation assemble validation failed: final row count, bridge count, or ID range mismatch')
  ELSE 'Step 9f-assemble-validate: observation final counts and ID range match plan'
END AS status_message
FROM expected e
CROSS JOIN expected_bridge eb
CROSS JOIN actual a;

DROP VIEW IF EXISTS stage.observation_all;
DROP TABLE IF EXISTS meta.resume_observation_chunk_plan;
DROP TABLE IF EXISTS meta.resume_observation_bridge_sources;
CHECKPOINT;

-- >>> FINALIZE DEATH START

SELECT 'Step 9g: finalize cdm.death' AS status_message;

CREATE OR REPLACE TABLE cdm.death AS
SELECT
  pb.person_id::BIGINT AS person_id,
  month_end_date(p.month_year_death) AS death_date,
  NULL::TIMESTAMP AS death_datetime,
  p.death_type_concept_id AS death_type_concept_id,
  NULL::INTEGER AS cause_concept_id,
  NULL::VARCHAR AS cause_source_value,
  NULL::INTEGER AS cause_source_concept_id
FROM stage.patient_universe p
JOIN stage.person_bridge pb
  ON p.patient_id = pb.patient_id
WHERE p.month_year_death IS NOT NULL;

CHECKPOINT;

-- >>> FINALIZE EPISODE START

SELECT 'Step 9h: finalize cdm.episode' AS status_message;

-- Episode candidates are small enough to number in one pass; the large-domain
-- chunked finalize machinery is intentionally not used here.
CREATE OR REPLACE TABLE stage.episode_numbered AS
SELECT
  ROW_NUMBER() OVER (
    ORDER BY person_id, episode_start_date, source_table, batch_id, event_row_id
  ) AS episode_id,
  *
FROM stage.episode_candidates;

CREATE OR REPLACE TABLE cdm.episode AS
SELECT
  episode_id::BIGINT AS episode_id,
  person_id::BIGINT AS person_id,
  episode_concept_id::INTEGER AS episode_concept_id,
  episode_start_date,
  episode_start_datetime,
  episode_end_date,
  episode_end_datetime,
  episode_parent_id::BIGINT AS episode_parent_id,
  episode_number::INTEGER AS episode_number,
  episode_object_concept_id::INTEGER AS episode_object_concept_id,
  episode_type_concept_id::INTEGER AS episode_type_concept_id,
  episode_source_value::VARCHAR AS episode_source_value,
  episode_source_concept_id::INTEGER AS episode_source_concept_id
FROM stage.episode_numbered;

CHECKPOINT;

-- >>> FINALIZE EPISODE EVENT START

SELECT 'Step 9i: finalize cdm.episode_event' AS status_message;

CREATE OR REPLACE TABLE cdm.episode_event AS
SELECT
  e.episode_id::BIGINT AS episode_id,
  c.condition_occurrence_id::BIGINT AS event_id,
  1147127::INTEGER AS episode_event_field_concept_id
FROM stage.episode_numbered e
JOIN stage.condition_id_bridge c
  ON e.source_table = c.source_table
 AND e.batch_id = c.batch_id
 AND e.event_row_id = c.event_row_id
UNION ALL
SELECT
  e.episode_id::BIGINT,
  p.procedure_occurrence_id::BIGINT,
  1147082::INTEGER
FROM stage.episode_numbered e
JOIN stage.procedure_id_bridge p
  ON e.source_table = p.source_table
 AND e.batch_id = p.batch_id
 AND e.event_row_id = p.event_row_id
UNION ALL
SELECT
  e.episode_id::BIGINT,
  d.drug_exposure_id::BIGINT,
  1147094::INTEGER
FROM stage.episode_numbered e
JOIN stage.drug_id_bridge d
  ON e.source_table = d.source_table
 AND e.batch_id = d.batch_id
 AND e.event_row_id = d.event_row_id
UNION ALL
SELECT
  e.episode_id::BIGINT,
  m.measurement_id::BIGINT,
  1147138::INTEGER
FROM stage.episode_numbered e
JOIN stage.measurement_id_bridge m
  ON e.source_table = m.source_table
 AND e.batch_id = m.batch_id
 AND e.event_row_id = m.event_row_id
UNION ALL
SELECT
  e.episode_id::BIGINT,
  o.observation_id::BIGINT,
  1147165::INTEGER
FROM stage.episode_numbered e
JOIN stage.observation_id_bridge o
  ON e.source_table = o.source_table
 AND e.batch_id = o.batch_id
 AND e.event_row_id = o.event_row_id;

DROP TABLE IF EXISTS stage.episode_numbered;
DROP VIEW IF EXISTS stage.episode_candidates;
CHECKPOINT;

-- >>> FINALIZE SUMMARY START

SELECT 'Step 10: build summary statistics' AS status_message;

CREATE OR REPLACE TABLE meta.source_row_counts AS
SELECT source_table, total_source_rows
FROM meta.global_source_row_counts
UNION ALL
SELECT
  source_table,
  SUM(total_source_rows)::BIGINT AS total_source_rows
FROM meta.batch_source_row_counts
GROUP BY source_table;

CREATE OR REPLACE TABLE meta.emitted_row_counts AS
SELECT source_table, emitted_rows
FROM meta.global_emitted_row_counts
UNION ALL
SELECT
  source_table,
  SUM(emitted_rows)::BIGINT AS emitted_rows
FROM meta.batch_emitted_row_counts
GROUP BY source_table;

CREATE OR REPLACE TABLE meta.standard_mapped_row_counts AS
SELECT source_table, standard_mapped_rows
FROM meta.global_standard_mapped_row_counts
UNION ALL
SELECT
  source_table,
  SUM(standard_mapped_rows)::BIGINT AS standard_mapped_rows
FROM meta.batch_standard_mapped_row_counts
GROUP BY source_table;

CREATE OR REPLACE TABLE meta.summary_stats AS
WITH emitted_counts AS (
  SELECT
    source_table,
    SUM(emitted_rows)::BIGINT AS emitted_rows
  FROM meta.emitted_row_counts
  GROUP BY source_table
),
standard_counts AS (
  SELECT
    source_table,
    SUM(standard_mapped_rows)::BIGINT AS standard_mapped_rows
  FROM meta.standard_mapped_row_counts
  GROUP BY source_table
),
base AS (
  SELECT
    src.source_table,
    src.total_source_rows,
    COALESCE(ec.emitted_rows, 0) AS emitted_rows,
    COALESCE(sc.standard_mapped_rows, 0) AS standard_mapped_rows
  FROM meta.source_row_counts src
  LEFT JOIN emitted_counts ec
    ON src.source_table = ec.source_table
  LEFT JOIN standard_counts sc
    ON src.source_table = sc.source_table
)
SELECT
  source_table,
  total_source_rows,
  emitted_rows,
  standard_mapped_rows,
  (emitted_rows - standard_mapped_rows) AS emitted_without_standard_concept_rows,
  (total_source_rows - emitted_rows) AS not_emitted_rows,
  ROUND(100.0 * emitted_rows / NULLIF(total_source_rows, 0), 4) AS emitted_pct,
  ROUND(100.0 * standard_mapped_rows / NULLIF(total_source_rows, 0), 4) AS standard_mapped_pct,
  ROUND(100.0 * (total_source_rows - emitted_rows) / NULLIF(total_source_rows, 0), 4) AS not_emitted_pct
FROM base
UNION ALL
SELECT
  'TOTAL' AS source_table,
  SUM(total_source_rows),
  SUM(emitted_rows),
  SUM(standard_mapped_rows),
  SUM(emitted_rows - standard_mapped_rows),
  SUM(total_source_rows - emitted_rows),
  ROUND(100.0 * SUM(emitted_rows) / NULLIF(SUM(total_source_rows), 0), 4),
  ROUND(100.0 * SUM(standard_mapped_rows) / NULLIF(SUM(total_source_rows), 0), 4),
  ROUND(100.0 * SUM(total_source_rows - emitted_rows) / NULLIF(SUM(total_source_rows), 0), 4)
FROM base;

DROP TABLE IF EXISTS meta.global_source_row_counts;
DROP TABLE IF EXISTS meta.global_emitted_row_counts;
DROP TABLE IF EXISTS meta.global_standard_mapped_row_counts;
DROP TABLE IF EXISTS meta.batch_source_row_counts;
DROP TABLE IF EXISTS meta.batch_emitted_row_counts;
DROP TABLE IF EXISTS meta.batch_standard_mapped_row_counts;
DROP TABLE IF EXISTS meta.source_row_counts;
DROP TABLE IF EXISTS meta.emitted_row_counts;
DROP TABLE IF EXISTS meta.standard_mapped_row_counts;

SELECT * FROM meta.summary_stats ORDER BY CASE WHEN source_table = 'TOTAL' THEN 1 ELSE 0 END, source_table;
