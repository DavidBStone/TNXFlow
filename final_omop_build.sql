-- ============================================================
-- final_omop_build.sql
-- Package cdm_build.duckdb into a final OMOP CDM v5.4 DuckDB database.
--
-- Default paths are rendered by run_final_omop_build.sh for:
--   <omop_dir>/cdm_build.duckdb
--   <raw_dir>
--   <vocab_dir>
--
-- ============================================================

-- Runtime behavior and final database initialization.
PRAGMA threads = 48;
PRAGMA memory_limit = '480GB';
PRAGMA temp_directory = '__TEMP_DIR__';
SET max_temp_directory_size = '3200GB';
SET preserve_insertion_order = false;

SET VARIABLE src_db = '__SRC_DB__';
SET VARIABLE raw_dir = '__RAW_DIR__';
SET VARIABLE vocab_dir = '__VOCAB_DIR__';
SET VARIABLE output_db = '__OUT_DB__';
SET VARIABLE run_id = '__RUN_ID__';
SET VARIABLE script_version = 'final_omop_build_v1';
SET VARIABLE rule_03_enabled = true;

ATTACH '__SRC_DB__' AS srcdb (READ_ONLY);

CREATE SCHEMA IF NOT EXISTS cdm;
CREATE SCHEMA IF NOT EXISTS vocab;
CREATE SCHEMA IF NOT EXISTS meta;
CREATE SCHEMA IF NOT EXISTS cohort;

SELECT current_timestamp AS event_time, 'stage 1 start: initialize final database' AS stage_message;

CREATE OR REPLACE MACRO omop_date_yyyymmdd(x) AS (
  CASE
    WHEN x IS NULL THEN NULL
    WHEN trim(CAST(x AS VARCHAR)) = '' THEN NULL
    ELSE CAST(strptime(trim(CAST(x AS VARCHAR)), '%Y%m%d') AS DATE)
  END
);

SELECT current_timestamp AS event_time, 'stage 1 finish: initialize final database' AS stage_message;

-- Copy populated CDM tables from cdm_build.duckdb.
-- These are direct CTAS copies. They preserve the source build's column names,
-- types, and row-level content without reshuffling or remapping.
SELECT current_timestamp AS event_time, 'stage 2 start: copy populated CDM tables' AS stage_message;

CREATE OR REPLACE TABLE cdm.person AS SELECT * FROM srcdb.cdm.person;
CREATE OR REPLACE TABLE cdm.visit_occurrence AS SELECT * FROM srcdb.cdm.visit_occurrence;
CREATE OR REPLACE TABLE cdm.condition_occurrence AS SELECT * FROM srcdb.cdm.condition_occurrence;
CREATE OR REPLACE TABLE cdm.procedure_occurrence AS SELECT * FROM srcdb.cdm.procedure_occurrence;
CREATE OR REPLACE TABLE cdm.drug_exposure AS SELECT * FROM srcdb.cdm.drug_exposure;
CREATE OR REPLACE TABLE cdm.measurement AS SELECT * FROM srcdb.cdm.measurement;
CREATE OR REPLACE TABLE cdm.observation AS SELECT * FROM srcdb.cdm.observation;
CREATE OR REPLACE TABLE cdm.device_exposure AS
SELECT
  device_exposure_id,
  person_id,
  device_concept_id,
  device_exposure_start_date,
  device_exposure_start_datetime,
  device_exposure_end_date,
  device_exposure_end_datetime,
  device_type_concept_id,
  unique_device_id,
  NULL::VARCHAR AS production_id,
  quantity,
  provider_id,
  visit_occurrence_id,
  visit_detail_id,
  device_source_value,
  device_source_concept_id,
  NULL::INTEGER AS unit_concept_id,
  NULL::INTEGER AS unit_source_concept_id,
  NULL::VARCHAR AS unit_source_value
FROM srcdb.cdm.device_exposure;
CREATE OR REPLACE TABLE cdm.death AS SELECT * FROM srcdb.cdm.death;
CREATE OR REPLACE TABLE cdm.episode AS SELECT * FROM srcdb.cdm.episode;
CREATE OR REPLACE TABLE cdm.episode_event AS SELECT * FROM srcdb.cdm.episode_event;

SELECT current_timestamp AS event_time, 'stage 2 finish: copy populated CDM tables' AS stage_message;

-- Instantiate missing OMOP CDM v5.4 tables.
-- These empty tables make the final database structurally ready for HADES/DQD.
SELECT current_timestamp AS event_time, 'stage 3 start: instantiate missing OMOP tables' AS stage_message;

CREATE OR REPLACE TABLE cdm.visit_detail (
  visit_detail_id BIGINT,
  person_id BIGINT,
  visit_detail_concept_id INTEGER,
  visit_detail_start_date DATE,
  visit_detail_start_datetime TIMESTAMP,
  visit_detail_end_date DATE,
  visit_detail_end_datetime TIMESTAMP,
  visit_detail_type_concept_id INTEGER,
  provider_id BIGINT,
  care_site_id BIGINT,
  admitted_from_concept_id INTEGER,
  discharged_to_concept_id INTEGER,
  preceding_visit_detail_id BIGINT,
  visit_detail_source_value VARCHAR,
  visit_detail_source_concept_id INTEGER,
  admitted_from_source_value VARCHAR,
  discharged_to_source_value VARCHAR,
  parent_visit_detail_id BIGINT,
  visit_occurrence_id BIGINT
);

CREATE OR REPLACE TABLE cdm.care_site (
  care_site_id BIGINT,
  care_site_name VARCHAR,
  place_of_service_concept_id INTEGER,
  location_id BIGINT,
  care_site_source_value VARCHAR,
  place_of_service_source_value VARCHAR
);

CREATE OR REPLACE TABLE cdm.provider (
  provider_id BIGINT,
  provider_name VARCHAR,
  npi VARCHAR,
  dea VARCHAR,
  specialty_concept_id INTEGER,
  care_site_id BIGINT,
  year_of_birth INTEGER,
  gender_concept_id INTEGER,
  provider_source_value VARCHAR,
  specialty_source_value VARCHAR,
  specialty_source_concept_id INTEGER,
  gender_source_value VARCHAR,
  gender_source_concept_id INTEGER
);

CREATE OR REPLACE TABLE cdm.location (
  location_id BIGINT,
  address_1 VARCHAR,
  address_2 VARCHAR,
  city VARCHAR,
  state VARCHAR,
  zip VARCHAR,
  county VARCHAR,
  location_source_value VARCHAR,
  country_concept_id INTEGER,
  country_source_value VARCHAR,
  latitude DOUBLE,
  longitude DOUBLE
);

CREATE OR REPLACE TABLE cdm.payer_plan_period (
  payer_plan_period_id BIGINT,
  person_id BIGINT,
  payer_plan_period_start_date DATE,
  payer_plan_period_end_date DATE,
  payer_concept_id INTEGER,
  payer_source_value VARCHAR,
  payer_source_concept_id INTEGER,
  plan_concept_id INTEGER,
  plan_source_value VARCHAR,
  plan_source_concept_id INTEGER,
  sponsor_concept_id INTEGER,
  sponsor_source_value VARCHAR,
  sponsor_source_concept_id INTEGER,
  family_source_value VARCHAR,
  stop_reason_concept_id INTEGER,
  stop_reason_source_value VARCHAR,
  stop_reason_source_concept_id INTEGER
);

CREATE OR REPLACE TABLE cdm.cost (
  cost_id BIGINT,
  cost_event_id BIGINT,
  cost_domain_id VARCHAR,
  cost_type_concept_id INTEGER,
  currency_concept_id INTEGER,
  total_charge DOUBLE,
  total_cost DOUBLE,
  total_paid DOUBLE,
  paid_by_payer DOUBLE,
  paid_by_patient DOUBLE,
  paid_patient_copay DOUBLE,
  paid_patient_coinsurance DOUBLE,
  paid_patient_deductible DOUBLE,
  paid_by_primary DOUBLE,
  paid_ingredient_cost DOUBLE,
  paid_dispensing_fee DOUBLE,
  payer_plan_period_id BIGINT,
  amount_allowed DOUBLE,
  revenue_code_concept_id INTEGER,
  revenue_code_source_value VARCHAR,
  drg_concept_id INTEGER,
  drg_source_value VARCHAR
);

CREATE OR REPLACE TABLE cdm.drug_era (
  drug_era_id BIGINT,
  person_id BIGINT,
  drug_concept_id INTEGER,
  drug_era_start_date DATE,
  drug_era_end_date DATE,
  drug_exposure_count INTEGER,
  gap_days INTEGER
);

CREATE OR REPLACE TABLE cdm.dose_era (
  dose_era_id BIGINT,
  person_id BIGINT,
  drug_concept_id INTEGER,
  unit_concept_id INTEGER,
  dose_value DOUBLE,
  dose_era_start_date DATE,
  dose_era_end_date DATE
);

CREATE OR REPLACE TABLE cdm.condition_era (
  condition_era_id BIGINT,
  person_id BIGINT,
  condition_concept_id INTEGER,
  condition_era_start_date DATE,
  condition_era_end_date DATE,
  condition_occurrence_count INTEGER
);

CREATE OR REPLACE TABLE cdm.specimen (
  specimen_id BIGINT,
  person_id BIGINT,
  specimen_concept_id INTEGER,
  specimen_type_concept_id INTEGER,
  specimen_date DATE,
  specimen_datetime TIMESTAMP,
  quantity DOUBLE,
  unit_concept_id INTEGER,
  anatomic_site_concept_id INTEGER,
  disease_status_concept_id INTEGER,
  specimen_source_id VARCHAR,
  specimen_source_value VARCHAR,
  unit_source_value VARCHAR,
  anatomic_site_source_value VARCHAR,
  disease_status_source_value VARCHAR
);

CREATE OR REPLACE TABLE cdm.note (
  note_id BIGINT,
  person_id BIGINT,
  note_date DATE,
  note_datetime TIMESTAMP,
  note_type_concept_id INTEGER,
  note_class_concept_id INTEGER,
  note_title VARCHAR,
  note_text VARCHAR,
  encoding_concept_id INTEGER,
  language_concept_id INTEGER,
  provider_id BIGINT,
  visit_occurrence_id BIGINT,
  visit_detail_id BIGINT,
  note_source_value VARCHAR,
  note_event_id BIGINT,
  note_event_field_concept_id INTEGER
);

CREATE OR REPLACE TABLE cdm.note_nlp (
  note_nlp_id BIGINT,
  note_id BIGINT,
  section_concept_id INTEGER,
  snippet VARCHAR,
  "offset" VARCHAR,
  lexical_variant VARCHAR,
  note_nlp_concept_id INTEGER,
  note_nlp_source_concept_id INTEGER,
  nlp_system VARCHAR,
  nlp_date DATE,
  nlp_datetime TIMESTAMP,
  term_exists VARCHAR,
  term_temporal VARCHAR,
  term_modifiers VARCHAR
);

CREATE OR REPLACE TABLE cdm.fact_relationship (
  domain_concept_id_1 INTEGER,
  fact_id_1 BIGINT,
  domain_concept_id_2 INTEGER,
  fact_id_2 BIGINT,
  relationship_concept_id INTEGER
);

CREATE OR REPLACE TABLE cdm.attribute_definition (
  attribute_definition_id BIGINT,
  attribute_name VARCHAR,
  attribute_description VARCHAR,
  attribute_type_concept_id INTEGER,
  attribute_syntax VARCHAR
);

CREATE OR REPLACE TABLE cdm.observation_period (
  observation_period_id BIGINT,
  person_id BIGINT,
  observation_period_start_date DATE,
  observation_period_end_date DATE,
  period_type_concept_id INTEGER
);

CREATE OR REPLACE TABLE cdm.cdm_source (
  cdm_source_name VARCHAR,
  cdm_source_abbreviation VARCHAR,
  cdm_holder VARCHAR,
  source_description VARCHAR,
  source_documentation_reference VARCHAR,
  cdm_etl_reference VARCHAR,
  source_release_date DATE,
  cdm_release_date DATE,
  cdm_version VARCHAR,
  cdm_version_concept_id INTEGER,
  vocabulary_version VARCHAR
);

CREATE OR REPLACE TABLE cdm.metadata (
  metadata_id BIGINT,
  metadata_concept_id INTEGER,
  metadata_type_concept_id INTEGER,
  name VARCHAR,
  value_as_string VARCHAR,
  value_as_number DOUBLE,
  value_as_concept_id INTEGER,
  metadata_date DATE,
  metadata_datetime TIMESTAMP
);

CREATE OR REPLACE TABLE cohort.cohort_definition (
  cohort_definition_id INTEGER,
  cohort_definition_name VARCHAR,
  cohort_definition_description VARCHAR,
  definition_type_concept_id INTEGER,
  cohort_definition_syntax VARCHAR,
  subject_concept_id INTEGER,
  cohort_initiation_date DATE
);

CREATE OR REPLACE TABLE cohort.cohort (
  cohort_definition_id INTEGER,
  subject_id BIGINT,
  cohort_start_date DATE,
  cohort_end_date DATE
);

SELECT current_timestamp AS event_time, 'stage 3 finish: instantiate missing OMOP tables' AS stage_message;

-- Load the standard vocabulary before cdm_source and metadata need concept
-- lookups or vocabulary_version.
SELECT current_timestamp AS event_time, 'stage 4 start: load standard vocabulary' AS stage_message;

CREATE OR REPLACE TABLE vocab.concept AS
SELECT
  CAST(concept_id AS INTEGER) AS concept_id,
  concept_name::VARCHAR AS concept_name,
  domain_id::VARCHAR AS domain_id,
  vocabulary_id::VARCHAR AS vocabulary_id,
  concept_class_id::VARCHAR AS concept_class_id,
  NULLIF(standard_concept, '')::VARCHAR AS standard_concept,
  concept_code::VARCHAR AS concept_code,
  omop_date_yyyymmdd(valid_start_date) AS valid_start_date,
  omop_date_yyyymmdd(valid_end_date) AS valid_end_date,
  NULLIF(invalid_reason, '')::VARCHAR AS invalid_reason
FROM read_csv(getvariable('vocab_dir') || '/CONCEPT.csv', delim = '\t', header = true, all_varchar = true, nullstr = '')
UNION ALL
SELECT
  CAST(concept_id AS INTEGER) AS concept_id,
  concept_name::VARCHAR AS concept_name,
  domain_id::VARCHAR AS domain_id,
  vocabulary_id::VARCHAR AS vocabulary_id,
  concept_class_id::VARCHAR AS concept_class_id,
  NULLIF(standard_concept, '')::VARCHAR AS standard_concept,
  concept_code::VARCHAR AS concept_code,
  omop_date_yyyymmdd(valid_start_date) AS valid_start_date,
  omop_date_yyyymmdd(valid_end_date) AS valid_end_date,
  NULLIF(invalid_reason, '')::VARCHAR AS invalid_reason
FROM read_csv(getvariable('vocab_dir') || '/CONCEPT_CPT4.csv', delim = '\t', header = true, all_varchar = true, nullstr = '');

CREATE OR REPLACE TABLE vocab.vocabulary AS
SELECT
  vocabulary_id::VARCHAR AS vocabulary_id,
  vocabulary_name::VARCHAR AS vocabulary_name,
  vocabulary_reference::VARCHAR AS vocabulary_reference,
  NULLIF(vocabulary_version, '')::VARCHAR AS vocabulary_version,
  CAST(vocabulary_concept_id AS INTEGER) AS vocabulary_concept_id
FROM read_csv(getvariable('vocab_dir') || '/VOCABULARY.csv', delim = '\t', header = true, all_varchar = true, nullstr = '');

CREATE OR REPLACE TABLE vocab.domain AS
SELECT
  domain_id::VARCHAR AS domain_id,
  domain_name::VARCHAR AS domain_name,
  CAST(domain_concept_id AS INTEGER) AS domain_concept_id
FROM read_csv(getvariable('vocab_dir') || '/DOMAIN.csv', delim = '\t', header = true, all_varchar = true, nullstr = '');

CREATE OR REPLACE TABLE vocab.concept_class AS
SELECT
  concept_class_id::VARCHAR AS concept_class_id,
  concept_class_name::VARCHAR AS concept_class_name,
  CAST(concept_class_concept_id AS INTEGER) AS concept_class_concept_id
FROM read_csv(getvariable('vocab_dir') || '/CONCEPT_CLASS.csv', delim = '\t', header = true, all_varchar = true, nullstr = '');

CREATE OR REPLACE TABLE vocab.concept_relationship AS
SELECT
  CAST(concept_id_1 AS INTEGER) AS concept_id_1,
  CAST(concept_id_2 AS INTEGER) AS concept_id_2,
  relationship_id::VARCHAR AS relationship_id,
  omop_date_yyyymmdd(valid_start_date) AS valid_start_date,
  omop_date_yyyymmdd(valid_end_date) AS valid_end_date,
  NULLIF(invalid_reason, '')::VARCHAR AS invalid_reason
FROM read_csv(getvariable('vocab_dir') || '/CONCEPT_RELATIONSHIP.csv', delim = '\t', header = true, all_varchar = true, nullstr = '');

CREATE OR REPLACE TABLE vocab.relationship AS
SELECT
  relationship_id::VARCHAR AS relationship_id,
  relationship_name::VARCHAR AS relationship_name,
  CAST(is_hierarchical AS VARCHAR) AS is_hierarchical,
  CAST(defines_ancestry AS VARCHAR) AS defines_ancestry,
  reverse_relationship_id::VARCHAR AS reverse_relationship_id,
  CAST(relationship_concept_id AS INTEGER) AS relationship_concept_id
FROM read_csv(getvariable('vocab_dir') || '/RELATIONSHIP.csv', delim = '\t', header = true, all_varchar = true, nullstr = '');

CREATE OR REPLACE TABLE vocab.concept_synonym AS
SELECT
  CAST(concept_id AS INTEGER) AS concept_id,
  concept_synonym_name::VARCHAR AS concept_synonym_name,
  CAST(language_concept_id AS INTEGER) AS language_concept_id
FROM read_csv(getvariable('vocab_dir') || '/CONCEPT_SYNONYM.csv', delim = '\t', header = true, all_varchar = true, nullstr = '');

CREATE OR REPLACE TABLE vocab.concept_ancestor AS
SELECT
  CAST(ancestor_concept_id AS INTEGER) AS ancestor_concept_id,
  CAST(descendant_concept_id AS INTEGER) AS descendant_concept_id,
  CAST(min_levels_of_separation AS INTEGER) AS min_levels_of_separation,
  CAST(max_levels_of_separation AS INTEGER) AS max_levels_of_separation
FROM read_csv(getvariable('vocab_dir') || '/CONCEPT_ANCESTOR.csv', delim = '\t', header = true, all_varchar = true, nullstr = '');

CREATE OR REPLACE TABLE vocab.drug_strength AS
SELECT
  CAST(drug_concept_id AS INTEGER) AS drug_concept_id,
  CAST(ingredient_concept_id AS INTEGER) AS ingredient_concept_id,
  CAST(NULLIF(amount_value, '') AS DOUBLE) AS amount_value,
  CAST(NULLIF(amount_unit_concept_id, '') AS INTEGER) AS amount_unit_concept_id,
  CAST(NULLIF(numerator_value, '') AS DOUBLE) AS numerator_value,
  CAST(NULLIF(numerator_unit_concept_id, '') AS INTEGER) AS numerator_unit_concept_id,
  CAST(NULLIF(denominator_value, '') AS DOUBLE) AS denominator_value,
  CAST(NULLIF(denominator_unit_concept_id, '') AS INTEGER) AS denominator_unit_concept_id,
  CAST(NULLIF(box_size, '') AS INTEGER) AS box_size,
  omop_date_yyyymmdd(valid_start_date) AS valid_start_date,
  omop_date_yyyymmdd(valid_end_date) AS valid_end_date,
  NULLIF(invalid_reason, '')::VARCHAR AS invalid_reason
FROM read_csv(getvariable('vocab_dir') || '/DRUG_STRENGTH.csv', delim = '\t', header = true, all_varchar = true, nullstr = '');

CREATE OR REPLACE TABLE vocab.source_to_concept_map (
  source_code VARCHAR,
  source_concept_id INTEGER,
  source_vocabulary_id VARCHAR,
  source_code_description VARCHAR,
  target_concept_id INTEGER,
  target_vocabulary_id VARCHAR,
  valid_start_date DATE,
  valid_end_date DATE,
  invalid_reason VARCHAR
);

SELECT current_timestamp AS event_time, 'stage 4 finish: load standard vocabulary' AS stage_message;

-- Populate cdm.observation_period from cdm.person.
SELECT current_timestamp AS event_time, 'stage 5 start: populate observation_period' AS stage_message;

CREATE OR REPLACE TEMP TABLE tmp_observation_date_candidates AS
SELECT
  person_id,
  MIN(visit_start_date) AS start_date,
  MAX(COALESCE(visit_end_date, visit_start_date)) AS end_date
FROM cdm.visit_occurrence
GROUP BY person_id

UNION ALL
-- Encounter-backed domain rows should already have visit_occurrence_id from
-- build_cdm. Only target known person-level sources that intentionally do not
-- link to visits, using build_cdm bridge tables to avoid broad NULL scans.
SELECT
  c.person_id,
  MIN(c.condition_start_date),
  MAX(COALESCE(c.condition_end_date, c.condition_start_date))
FROM srcdb.stage.condition_id_bridge AS b
JOIN cdm.condition_occurrence AS c
  ON c.condition_occurrence_id = b.condition_occurrence_id
WHERE b.source_table = 'tumor'
  AND c.visit_occurrence_id IS NULL
GROUP BY c.person_id

UNION ALL
SELECT
  p.person_id,
  MIN(p.procedure_date),
  MAX(COALESCE(p.procedure_end_date, p.procedure_date))
FROM srcdb.stage.procedure_id_bridge AS b
JOIN cdm.procedure_occurrence AS p
  ON p.procedure_occurrence_id = b.procedure_occurrence_id
WHERE b.source_table = 'oncology_treatment'
  AND p.visit_occurrence_id IS NULL
GROUP BY p.person_id

UNION ALL
SELECT
  d.person_id,
  MIN(d.drug_exposure_start_date),
  MAX(COALESCE(d.drug_exposure_end_date, d.drug_exposure_start_date))
FROM srcdb.stage.drug_id_bridge AS b
JOIN cdm.drug_exposure AS d
  ON d.drug_exposure_id = b.drug_exposure_id
WHERE b.source_table = 'oncology_treatment'
  AND d.visit_occurrence_id IS NULL
GROUP BY d.person_id

UNION ALL
SELECT
  m.person_id,
  MIN(m.measurement_date),
  MAX(m.measurement_date)
FROM srcdb.stage.measurement_id_bridge AS b
JOIN cdm.measurement AS m
  ON m.measurement_id = b.measurement_id
WHERE b.source_table IN ('tumor_properties', 'tumor', 'genomic')
  AND m.visit_occurrence_id IS NULL
GROUP BY m.person_id

UNION ALL
SELECT
  o.person_id,
  MIN(o.observation_date),
  MAX(o.observation_date)
FROM srcdb.stage.observation_id_bridge AS b
JOIN cdm.observation AS o
  ON o.observation_id = b.observation_id
WHERE b.source_table IN ('oncology_treatment', 'genomic')
  AND o.visit_occurrence_id IS NULL
GROUP BY o.person_id

UNION ALL
SELECT person_id, MIN(death_date), MAX(death_date)
FROM cdm.death
GROUP BY person_id

UNION ALL
SELECT person_id, MIN(episode_start_date), MAX(COALESCE(episode_end_date, episode_start_date))
FROM cdm.episode
GROUP BY person_id;

CREATE OR REPLACE TEMP TABLE tmp_observation_period_by_person AS
SELECT
  p.person_id,
  MIN(d.start_date) AS observation_period_start_date,
  MAX(d.end_date) AS observation_period_end_date
FROM cdm.person AS p
LEFT JOIN tmp_observation_date_candidates AS d
  ON d.person_id = p.person_id
GROUP BY p.person_id;

CREATE OR REPLACE TEMP TABLE tmp_observation_period_numbered AS
SELECT
  row_number() OVER (ORDER BY person_id)::BIGINT AS observation_period_id,
  person_id,
  observation_period_start_date,
  observation_period_end_date
FROM tmp_observation_period_by_person;

-- Rule 03: remove persons whose inferred observation period is missing or reversed.
CREATE OR REPLACE TEMP TABLE tmp_rule_03_excluded_person AS
SELECT person_id
FROM tmp_observation_period_numbered
WHERE getvariable('rule_03_enabled')
  AND (
    observation_period_start_date IS NULL
    OR observation_period_end_date IS NULL
    OR observation_period_start_date > observation_period_end_date
  );

DELETE FROM cdm.episode_event
WHERE episode_id IN (
  SELECT e.episode_id
  FROM cdm.episode AS e
  JOIN tmp_rule_03_excluded_person AS x USING (person_id)
);
DELETE FROM cdm.condition_occurrence WHERE person_id IN (SELECT person_id FROM tmp_rule_03_excluded_person);
DELETE FROM cdm.procedure_occurrence WHERE person_id IN (SELECT person_id FROM tmp_rule_03_excluded_person);
DELETE FROM cdm.drug_exposure WHERE person_id IN (SELECT person_id FROM tmp_rule_03_excluded_person);
DELETE FROM cdm.device_exposure WHERE person_id IN (SELECT person_id FROM tmp_rule_03_excluded_person);
DELETE FROM cdm.measurement WHERE person_id IN (SELECT person_id FROM tmp_rule_03_excluded_person);
DELETE FROM cdm.observation WHERE person_id IN (SELECT person_id FROM tmp_rule_03_excluded_person);
DELETE FROM cdm.death WHERE person_id IN (SELECT person_id FROM tmp_rule_03_excluded_person);
DELETE FROM cdm.episode WHERE person_id IN (SELECT person_id FROM tmp_rule_03_excluded_person);
DELETE FROM cdm.visit_occurrence WHERE person_id IN (SELECT person_id FROM tmp_rule_03_excluded_person);
DELETE FROM cdm.person WHERE person_id IN (SELECT person_id FROM tmp_rule_03_excluded_person);

CREATE OR REPLACE TABLE meta.observation_period_null_dates AS
SELECT
  observation_period_id,
  person_id,
  observation_period_start_date AS original_observation_period_start_date,
  observation_period_end_date AS original_observation_period_end_date,
  NULL::DATE AS replacement_observation_period_start_date,
  NULL::DATE AS replacement_observation_period_end_date
FROM tmp_observation_period_numbered
WHERE NOT getvariable('rule_03_enabled')
  AND (
    observation_period_start_date IS NULL
    OR observation_period_end_date IS NULL
  );

INSERT INTO cdm.observation_period
SELECT
  observation_period_id,
  person_id,
  observation_period_start_date,
  observation_period_end_date,
  32882::INTEGER AS period_type_concept_id -- Standard algorithm from EHR
FROM tmp_observation_period_numbered
ANTI JOIN tmp_rule_03_excluded_person AS x USING (person_id);

SELECT current_timestamp AS event_time, 'stage 5 finish: populate observation_period' AS stage_message;

-- Sidecar views used by cdm_source, metadata, and cohort_definition.
SELECT current_timestamp AS event_time, 'stage 6 start: read sidecar metadata' AS stage_message;

CREATE OR REPLACE TEMP VIEW raw_readme AS
SELECT content AS readme_text
FROM read_text(getvariable('raw_dir') || '/readme.txt');

CREATE OR REPLACE TEMP VIEW raw_dataset_details AS
SELECT *
FROM read_csv(getvariable('raw_dir') || '/dataset_details.csv', header = true, all_varchar = true);

CREATE OR REPLACE TEMP VIEW raw_cohort_details AS
SELECT *
FROM read_csv(getvariable('raw_dir') || '/cohort_details.csv', header = true, all_varchar = true);

CREATE OR REPLACE TEMP VIEW raw_manifest AS
SELECT *
FROM read_csv(getvariable('raw_dir') || '/manifest.csv', header = true, all_varchar = true);

CREATE OR REPLACE TEMP VIEW parsed_readme AS
SELECT
  readme_text,
  regexp_extract(readme_text, 'Study Name: ([^\n]+)', 1) AS study_name,
  regexp_extract(readme_text, 'Network Name: ([^\n]+)', 1) AS network_name,
  regexp_extract(readme_text, 'Total number of HCOs: ([0-9]+)', 1) AS readme_hco_count,
  regexp_extract(readme_text, 'Total number of unique patients: ([0-9]+)', 1) AS readme_patient_count,
  regexp_extract(readme_text, 'Requested by: ([^\n]+)', 1) AS requested_by,
  regexp_extract(readme_text, 'Requested on: ([^\n]+)', 1) AS requested_on,
  regexp_extract(readme_text, 'Created on: ([^\n]+)', 1) AS created_on,
  regexp_extract(readme_text, '(https://live[^\n]+available-datasets)', 1) AS available_dataset_url
FROM raw_readme;

SELECT current_timestamp AS event_time, 'stage 6 finish: read sidecar metadata' AS stage_message;

-- Populate cdm.cdm_source, cdm.metadata, and cohort.cohort_definition.
SELECT current_timestamp AS event_time, 'stage 7 start: populate source metadata and cohort_definition' AS stage_message;

INSERT INTO cdm.cdm_source
SELECT
  concat('TriNetX OMOP final - ', COALESCE(NULLIF(pr.study_name, ''), 'unknown study')) AS cdm_source_name,
  'TriNetX_OMOP_final' AS cdm_source_abbreviation,
  COALESCE(NULLIF(dd.network_name, ''), NULLIF(pr.network_name, ''), 'TriNetX') AS cdm_holder,
  concat(
    'TriNetX exported cohorts=', COALESCE((
      SELECT string_agg(cohort_name, ', ' ORDER BY TRY_CAST(cohort_number AS INTEGER))
      FROM raw_cohort_details
    ), 'unknown'),
    '; network=', COALESCE(NULLIF(dd.network_name, ''), NULLIF(pr.network_name, ''), 'unknown'),
    '; unique_patients=', COALESCE(NULLIF(dd.total_number_unique_patients, ''), NULLIF(pr.readme_patient_count, ''), 'unknown'),
    '; hcos=', COALESCE(NULLIF(dd.total_number_HCOs, ''), NULLIF(pr.readme_hco_count, ''), 'unknown')
  ) AS source_description,
  COALESCE(NULLIF(pr.available_dataset_url, ''), getvariable('raw_dir') || '/readme.txt') AS source_documentation_reference,
  'final_omop_build.sql' AS cdm_etl_reference,
  CASE
    WHEN dd.date_created IS NOT NULL AND length(dd.date_created) = 8 THEN omop_date_yyyymmdd(dd.date_created)
    ELSE NULL
  END AS source_release_date,
  current_date AS cdm_release_date,
  '5.4' AS cdm_version,
  COALESCE((
    SELECT concept_id
    FROM vocab.concept
    WHERE vocabulary_id = 'CDM'
      AND concept_class_id = 'CDM'
      AND standard_concept = 'S'
      AND invalid_reason IS NULL
      AND concept_code LIKE 'CDM v5.4.%'
    ORDER BY concept_code DESC
    LIMIT 1
  ), 0)::INTEGER AS cdm_version_concept_id,
  COALESCE((
    SELECT vocabulary_version
    FROM vocab.vocabulary
    WHERE vocabulary_id = 'None'
    LIMIT 1
  ), (
    SELECT max(vocabulary_version)
    FROM vocab.vocabulary
    WHERE vocabulary_version IS NOT NULL
  ), 'unknown') AS vocabulary_version
FROM parsed_readme AS pr
CROSS JOIN raw_dataset_details AS dd;

-- Compact provenance facts.
INSERT INTO cdm.metadata
WITH facts AS (
  SELECT 'run_id' AS name, getvariable('run_id') AS value_as_string
  UNION ALL SELECT 'script_version', getvariable('script_version')
  UNION ALL SELECT 'source_database', getvariable('src_db')
  UNION ALL SELECT 'raw_trinetx_dir', getvariable('raw_dir')
  UNION ALL SELECT 'vocabulary_dir', getvariable('vocab_dir')
  UNION ALL SELECT 'study_name', study_name FROM parsed_readme
  UNION ALL SELECT 'readme_text', readme_text FROM parsed_readme
  UNION ALL SELECT 'network_name', network_name FROM parsed_readme
  UNION ALL SELECT 'readme_total_hcos', readme_hco_count FROM parsed_readme
  UNION ALL SELECT 'readme_total_unique_patients', readme_patient_count FROM parsed_readme
  UNION ALL SELECT 'requested_by', requested_by FROM parsed_readme
  UNION ALL SELECT 'requested_on', requested_on FROM parsed_readme
  UNION ALL SELECT 'created_on', created_on FROM parsed_readme
  UNION ALL SELECT 'available_dataset_url', available_dataset_url FROM parsed_readme
  UNION ALL SELECT concat('cohort_name:', cohort_number), cohort_name FROM raw_cohort_details
  UNION ALL SELECT 'dataset_total_number_unique_patients', total_number_unique_patients FROM raw_dataset_details
  UNION ALL SELECT 'dataset_total_number_hcos', total_number_HCOs FROM raw_dataset_details
  UNION ALL SELECT 'dataset_date_created', date_created FROM raw_dataset_details
  UNION ALL SELECT concat('manifest_row_count:', file), row_count FROM raw_manifest
  UNION ALL SELECT concat('manifest_unique_patient_count:', file), unique_patient_count FROM raw_manifest
)
SELECT
  row_number() OVER (ORDER BY name, value_as_string)::BIGINT AS metadata_id,
  0::INTEGER AS metadata_concept_id,
  0::INTEGER AS metadata_type_concept_id,
  name,
  value_as_string,
  TRY_CAST(value_as_string AS DOUBLE) AS value_as_number,
  0::INTEGER AS value_as_concept_id,
  current_date AS metadata_date,
  current_timestamp AS metadata_datetime
FROM facts
WHERE value_as_string IS NOT NULL
  AND value_as_string <> '';

-- One cohort_definition row for each exported TriNetX cohort.
INSERT INTO cohort.cohort_definition
SELECT
  CAST(cohort_number AS INTEGER) AS cohort_definition_id,
  cohort_name AS cohort_definition_name,
  concat('TriNetX cohort membership for ', cohort_name, '; total_patient_records=', total_patient_records) AS cohort_definition_description,
  32882::INTEGER AS definition_type_concept_id,
  'Membership is imported from patient_cohort.csv. Date selectors, when configured for this cohort in cohort.yaml, use the earliest matching event date for both cohort start and end. Without selectors, the OMOP observation period supplies the dates. Memberships without usable dates are excluded. The source README is retained in the readme_text entry in cdm.metadata.' AS cohort_definition_syntax,
  1147314::INTEGER AS subject_concept_id,
  CASE
    WHEN dd.date_created IS NOT NULL AND length(dd.date_created) = 8 THEN omop_date_yyyymmdd(dd.date_created)
    ELSE current_date
  END AS cohort_initiation_date
FROM raw_cohort_details AS cd
CROSS JOIN raw_dataset_details AS dd;

SELECT current_timestamp AS event_time, 'stage 7 finish: populate source metadata and cohort_definition' AS stage_message;

SELECT current_timestamp AS event_time, 'stage 8 start: populate cohort' AS stage_message;

CREATE OR REPLACE TEMP TABLE tmp_patient_cohort_source AS
SELECT DISTINCT
  TRY_CAST(NULLIF(trim(cohort_number), '') AS INTEGER) AS cohort_definition_id,
  patient_id::VARCHAR AS patient_id
FROM read_csv(getvariable('raw_dir') || '/patient_cohort.csv', header = true, all_varchar = true);

SELECT CASE WHEN EXISTS (
  SELECT 1 FROM tmp_patient_cohort_source
  WHERE cohort_definition_id IS NULL OR cohort_definition_id < 1
     OR patient_id IS NULL OR trim(patient_id) = ''
) THEN error('patient_cohort.csv contains an invalid cohort number or patient_id')
  ELSE TRUE END;

SELECT CASE WHEN EXISTS (
  SELECT 1
  FROM tmp_patient_cohort_source AS pc
  LEFT JOIN raw_cohort_details AS cd
    ON TRY_CAST(cd.cohort_number AS INTEGER) = pc.cohort_definition_id
  WHERE cd.cohort_number IS NULL
) THEN error('patient_cohort.csv references a cohort missing from cohort_details.csv')
  ELSE TRUE END;

-- The renderer supplies configured cohort numbers; NULL represents none.
SELECT CASE WHEN EXISTS (
  SELECT requested.cohort_definition_id
  FROM (VALUES __COHORT_REQUESTED_ROWS__) AS requested(cohort_definition_id)
  LEFT JOIN raw_cohort_details AS cd
    ON TRY_CAST(cd.cohort_number AS INTEGER) = requested.cohort_definition_id
  WHERE requested.cohort_definition_id IS NOT NULL
    AND cd.cohort_number IS NULL
) THEN error('cohort.yaml references a cohort number missing from cohort_details.csv')
  ELSE TRUE END;

CREATE OR REPLACE TEMP TABLE tmp_cohort_membership AS
SELECT DISTINCT
  pc.cohort_definition_id,
  pb.person_id AS subject_id
FROM tmp_patient_cohort_source AS pc
JOIN srcdb.stage.person_bridge AS pb
  ON pb.patient_id = pc.patient_id
JOIN cdm.person AS p
  ON p.person_id = pb.person_id;

-- Unconfigured cohorts use observation periods; configured cohorts use the
-- earliest matching event date. Only the selector queries are generated.
CREATE OR REPLACE TEMP TABLE tmp_cohort_dates AS
SELECT
  m.cohort_definition_id,
  m.subject_id,
  op.observation_period_start_date AS cohort_start_date,
  op.observation_period_end_date AS cohort_end_date
FROM tmp_cohort_membership AS m
JOIN cdm.observation_period AS op ON op.person_id = m.subject_id
WHERE __COHORT_DEFAULT_FILTER__
UNION ALL
SELECT
  cohort_definition_id,
  subject_id,
  MIN(cohort_date) AS cohort_start_date,
  MIN(cohort_date) AS cohort_end_date
FROM (
-- >>> COHORT EVENT DATE QUERIES START
-- Resolved selector queries are inserted by the final-build renderer.
-- >>> COHORT EVENT DATE QUERIES END
) AS event_matches
GROUP BY cohort_definition_id, subject_id;

CREATE OR REPLACE TEMP TABLE tmp_cohort_candidates AS
SELECT
  m.cohort_definition_id,
  m.subject_id,
  d.cohort_start_date,
  d.cohort_end_date
FROM tmp_cohort_membership AS m
LEFT JOIN tmp_cohort_dates AS d
  ON d.cohort_definition_id = m.cohort_definition_id
 AND d.subject_id = m.subject_id;

CREATE OR REPLACE TABLE meta.cohort_null_dates AS
SELECT
  c.cohort_definition_id,
  c.subject_id,
  c.cohort_start_date AS original_cohort_start_date,
  c.cohort_end_date AS original_cohort_end_date,
  NULL::DATE AS replacement_cohort_start_date,
  NULL::DATE AS replacement_cohort_end_date
FROM tmp_cohort_candidates AS c
WHERE c.cohort_start_date IS NULL
   OR c.cohort_end_date IS NULL
   OR c.cohort_start_date > c.cohort_end_date;

INSERT INTO cohort.cohort
SELECT
  cohort_definition_id,
  subject_id,
  cohort_start_date,
  cohort_end_date
FROM tmp_cohort_candidates
WHERE cohort_start_date IS NOT NULL
  AND cohort_end_date IS NOT NULL
  AND cohort_start_date <= cohort_end_date;

SELECT current_timestamp AS event_time, 'stage 8 finish: populate cohort' AS stage_message;

-- Final run summary and table counts.
SELECT current_timestamp AS event_time, 'stage 9 start: final metadata' AS stage_message;

CREATE OR REPLACE TEMP TABLE tmp_final_cdm_row_counts AS
SELECT *
FROM (
  VALUES
    ('attribute_definition', (SELECT COUNT(*) FROM cdm.attribute_definition)),
    ('care_site', (SELECT COUNT(*) FROM cdm.care_site)),
    ('person', (SELECT COUNT(*) FROM cdm.person)),
    ('visit_occurrence', (SELECT COUNT(*) FROM cdm.visit_occurrence)),
    ('visit_detail', (SELECT COUNT(*) FROM cdm.visit_detail)),
    ('condition_occurrence', (SELECT COUNT(*) FROM cdm.condition_occurrence)),
    ('condition_era', (SELECT COUNT(*) FROM cdm.condition_era)),
    ('procedure_occurrence', (SELECT COUNT(*) FROM cdm.procedure_occurrence)),
    ('drug_exposure', (SELECT COUNT(*) FROM cdm.drug_exposure)),
    ('drug_era', (SELECT COUNT(*) FROM cdm.drug_era)),
    ('dose_era', (SELECT COUNT(*) FROM cdm.dose_era)),
    ('measurement', (SELECT COUNT(*) FROM cdm.measurement)),
    ('observation', (SELECT COUNT(*) FROM cdm.observation)),
    ('device_exposure', (SELECT COUNT(*) FROM cdm.device_exposure)),
    ('death', (SELECT COUNT(*) FROM cdm.death)),
    ('episode', (SELECT COUNT(*) FROM cdm.episode)),
    ('episode_event', (SELECT COUNT(*) FROM cdm.episode_event)),
    ('note', (SELECT COUNT(*) FROM cdm.note)),
    ('note_nlp', (SELECT COUNT(*) FROM cdm.note_nlp)),
    ('specimen', (SELECT COUNT(*) FROM cdm.specimen)),
    ('fact_relationship', (SELECT COUNT(*) FROM cdm.fact_relationship)),
    ('location', (SELECT COUNT(*) FROM cdm.location)),
    ('provider', (SELECT COUNT(*) FROM cdm.provider)),
    ('payer_plan_period', (SELECT COUNT(*) FROM cdm.payer_plan_period)),
    ('cost', (SELECT COUNT(*) FROM cdm.cost)),
    ('observation_period', (SELECT COUNT(*) FROM cdm.observation_period)),
    ('cdm_source', (SELECT COUNT(*) FROM cdm.cdm_source)),
    ('metadata', (SELECT COUNT(*) FROM cdm.metadata))
) AS t(table_name, row_count);

CREATE OR REPLACE TEMP TABLE tmp_cohort_row_counts AS
SELECT *
FROM (
  VALUES
    ('cohort_definition', (SELECT COUNT(*) FROM cohort.cohort_definition)),
    ('cohort', (SELECT COUNT(*) FROM cohort.cohort))
) AS t(table_name, row_count);

CREATE OR REPLACE TEMP TABLE tmp_vocabulary_row_counts AS
SELECT *
FROM (
  VALUES
    ('concept', (SELECT COUNT(*) FROM vocab.concept)),
    ('vocabulary', (SELECT COUNT(*) FROM vocab.vocabulary)),
    ('domain', (SELECT COUNT(*) FROM vocab.domain)),
    ('concept_class', (SELECT COUNT(*) FROM vocab.concept_class)),
    ('concept_relationship', (SELECT COUNT(*) FROM vocab.concept_relationship)),
    ('relationship', (SELECT COUNT(*) FROM vocab.relationship)),
    ('concept_synonym', (SELECT COUNT(*) FROM vocab.concept_synonym)),
    ('concept_ancestor', (SELECT COUNT(*) FROM vocab.concept_ancestor)),
    ('drug_strength', (SELECT COUNT(*) FROM vocab.drug_strength)),
    ('source_to_concept_map', (SELECT COUNT(*) FROM vocab.source_to_concept_map))
) AS t(table_name, row_count);

CREATE OR REPLACE TABLE meta.final_build_summary AS
SELECT
  metric,
  value,
  current_timestamp AS generated_at
FROM (
  VALUES
    ('run_id', getvariable('run_id')),
    ('script_version', getvariable('script_version')),
    ('source_database', getvariable('src_db')),
    ('raw_trinetx_dir', getvariable('raw_dir')),
    ('vocabulary_dir', getvariable('vocab_dir')),
    ('output_database', getvariable('output_db')),
    ('cdm_version_target', '5.4'),
    ('cohort_rows', (SELECT COUNT(*)::VARCHAR FROM cohort.cohort)),
    ('cohort_null_date_archive_rows', (SELECT COUNT(*)::VARCHAR FROM meta.cohort_null_dates)),
    ('observation_period_rows', (SELECT COUNT(*)::VARCHAR FROM cdm.observation_period)),
    ('observation_period_null_date_rows', (SELECT COUNT(*)::VARCHAR FROM cdm.observation_period WHERE observation_period_start_date IS NULL OR observation_period_end_date IS NULL)),
    ('observation_period_null_date_archive_rows', (SELECT COUNT(*)::VARCHAR FROM meta.observation_period_null_dates))
) AS t(metric, value);

CREATE OR REPLACE TABLE meta.table_counts AS
SELECT
  table_schema,
  table_name,
  row_count,
  CASE
    WHEN table_schema = 'cdm' THEN 'cdm'
    WHEN table_schema = 'cohort' THEN 'cohort'
    WHEN table_schema = 'vocab' THEN 'vocab'
    ELSE 'meta'
  END AS table_group,
  current_timestamp AS generated_at
FROM (
  SELECT 'cdm' AS table_schema, table_name, row_count FROM tmp_final_cdm_row_counts
  UNION ALL
  SELECT 'cohort', table_name, row_count FROM tmp_cohort_row_counts
  UNION ALL
  SELECT 'vocab', table_name, row_count FROM tmp_vocabulary_row_counts
  UNION ALL
  SELECT 'meta', 'final_build_summary', COUNT(*)::BIGINT FROM meta.final_build_summary
  UNION ALL
  SELECT 'meta', 'cohort_null_dates', COUNT(*)::BIGINT FROM meta.cohort_null_dates
  UNION ALL
  SELECT 'meta', 'observation_period_null_dates', COUNT(*)::BIGINT FROM meta.observation_period_null_dates
) AS t(table_schema, table_name, row_count);

INSERT INTO meta.table_counts
SELECT
  'meta',
  'table_counts',
  (SELECT (COUNT(*) + 1)::BIGINT FROM meta.table_counts),
  'meta',
  current_timestamp;

SELECT current_timestamp AS event_time, 'stage 9 finish: final metadata' AS stage_message;

CHECKPOINT;
