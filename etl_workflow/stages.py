"""Seven stage contracts resolved from a frozen configuration snapshot."""

from dataclasses import asdict, dataclass, field
from pathlib import Path

from etl_config_resolver.policies import POLICY_IDS, STAGE_RULES
from etl_sql_renderer.renderers.format import ONCOLOGY_TABLES, SCHEMAS, TABLES
from . import WorkflowError


CONTRACT_VERSION = 1
STAGES = (
    "RAW_DEDUP", "FORMAT_TRINETX", "DUPLICATE_CHECK", "DEDUPLICATION",
    "BUILD_CDM", "FINAL_OMOP_BUILD", "OMOP_DQD",
)
FORMATTED_COLUMNS = {name: " ".join(SCHEMAS[name]) for name in TABLES}
FORMATTED_TABLES = TABLES
DUPCHECK_INPUTS = ("encounter", "lab_result", "vitals_signs", "medication_drug",
                   "medication_ingredient", "diagnosis", "procedure")
DUPCHECK_TABLES = tuple("dupcheck." + name for name in DUPCHECK_INPUTS) + tuple(
    "dupcheck." + name for name in (
        "type_1_duplicate_groups", "type_2_duplicate_groups", "type_2_unique_duplicate_encounters",
        "type_3_duplicate_groups", "type_3_unique_encounters", "summary_statistics",
        "type_2_lab_counts", "type_2_vitals_counts", "type_2_diagnosis_counts",
        "type_2_procedure_counts", "type_2_medication_counts",
    )
)
METADATA_FILES = ("patient_cohort.csv", "readme.txt", "cohort_details.csv",
                  "dataset_details.csv", "manifest.csv")
VOCAB_FILES = ("CONCEPT.csv", "CONCEPT_CPT4.csv", "CONCEPT_ANCESTOR.csv",
               "CONCEPT_CLASS.csv", "CONCEPT_RELATIONSHIP.csv", "CONCEPT_SYNONYM.csv",
               "DOMAIN.csv", "DRUG_STRENGTH.csv", "RELATIONSHIP.csv", "VOCABULARY.csv")
CDM_BUILD_TABLES = tuple("cdm." + name for name in (
    "person", "visit_occurrence", "condition_occurrence", "procedure_occurrence",
    "measurement", "drug_exposure", "device_exposure", "observation", "death",
    "episode", "episode_event",
)) + ("meta.summary_stats",)
FINAL_TABLES = CDM_BUILD_TABLES[:-1] + tuple("cdm." + name for name in (
    "visit_detail", "care_site", "provider", "location", "payer_plan_period", "cost",
    "drug_era", "dose_era", "condition_era", "specimen", "note", "note_nlp",
    "fact_relationship", "attribute_definition", "observation_period", "cdm_source", "metadata",
)) + tuple("vocab." + name for name in (
    "concept", "vocabulary", "domain", "concept_class", "concept_relationship",
    "relationship", "concept_synonym", "concept_ancestor", "drug_strength", "source_to_concept_map",
)) + ("cohort.cohort", "cohort.cohort_definition", "meta.observation_period_null_dates",
      "meta.cohort_null_dates", "meta.final_build_summary", "meta.table_counts")


# Required database schemas; extensions are allowed.
def columns(**groups):
    return {name: kind.replace("_", " ") for kind, names in groups.items() for name in names.split()}


FINAL_SCHEMAS = {
    'cdm.attribute_definition': columns(
        BIGINT='attribute_definition_id',
        VARCHAR='attribute_name attribute_description attribute_syntax',
        INTEGER='attribute_type_concept_id',
    ),
    'cdm.care_site': columns(
        BIGINT='care_site_id location_id',
        VARCHAR='care_site_name care_site_source_value place_of_service_source_value',
        INTEGER='place_of_service_concept_id',
    ),
    'cdm.cdm_source': columns(
        VARCHAR='cdm_source_name cdm_source_abbreviation cdm_holder source_description source_documentation_reference cdm_etl_reference cdm_version vocabulary_version',
        DATE='source_release_date cdm_release_date',
        INTEGER='cdm_version_concept_id',
    ),
    'cdm.condition_era': columns(
        BIGINT='condition_era_id person_id',
        INTEGER='condition_concept_id condition_occurrence_count',
        DATE='condition_era_start_date condition_era_end_date',
    ),
    'cdm.condition_occurrence': columns(
        BIGINT='condition_occurrence_id person_id provider_id visit_occurrence_id visit_detail_id',
        INTEGER='condition_concept_id condition_type_concept_id condition_status_concept_id condition_source_concept_id',
        DATE='condition_start_date condition_end_date',
        TIMESTAMP='condition_start_datetime condition_end_datetime',
        VARCHAR='stop_reason condition_source_value condition_status_source_value',
    ),
    'cdm.cost': columns(
        BIGINT='cost_id cost_event_id payer_plan_period_id',
        VARCHAR='cost_domain_id revenue_code_source_value drg_source_value',
        INTEGER='cost_type_concept_id currency_concept_id revenue_code_concept_id drg_concept_id',
        DOUBLE='total_charge total_cost total_paid paid_by_payer paid_by_patient paid_patient_copay paid_patient_coinsurance paid_patient_deductible paid_by_primary paid_ingredient_cost paid_dispensing_fee amount_allowed',
    ),
    'cdm.death': columns(
        BIGINT='person_id',
        DATE='death_date',
        TIMESTAMP='death_datetime',
        INTEGER='death_type_concept_id cause_concept_id cause_source_concept_id',
        VARCHAR='cause_source_value',
    ),
    'cdm.device_exposure': columns(
        BIGINT='device_exposure_id person_id provider_id visit_occurrence_id visit_detail_id',
        INTEGER='device_concept_id device_type_concept_id quantity device_source_concept_id unit_concept_id unit_source_concept_id',
        DATE='device_exposure_start_date device_exposure_end_date',
        TIMESTAMP='device_exposure_start_datetime device_exposure_end_datetime',
        VARCHAR='unique_device_id production_id device_source_value unit_source_value',
    ),
    'cdm.dose_era': columns(
        BIGINT='dose_era_id person_id',
        INTEGER='drug_concept_id unit_concept_id',
        DOUBLE='dose_value',
        DATE='dose_era_start_date dose_era_end_date',
    ),
    'cdm.drug_era': columns(
        BIGINT='drug_era_id person_id',
        INTEGER='drug_concept_id drug_exposure_count gap_days',
        DATE='drug_era_start_date drug_era_end_date',
    ),
    'cdm.drug_exposure': columns(
        BIGINT='drug_exposure_id person_id provider_id visit_occurrence_id visit_detail_id',
        INTEGER='drug_concept_id drug_type_concept_id refills days_supply route_concept_id drug_source_concept_id',
        DATE='drug_exposure_start_date drug_exposure_end_date verbatim_end_date',
        TIMESTAMP='drug_exposure_start_datetime drug_exposure_end_datetime',
        VARCHAR='stop_reason sig lot_number drug_source_value route_source_value dose_unit_source_value',
        DOUBLE='quantity',
    ),
    'cdm.episode': columns(
        BIGINT='episode_id person_id episode_parent_id',
        INTEGER='episode_concept_id episode_number episode_object_concept_id episode_type_concept_id episode_source_concept_id',
        DATE='episode_start_date episode_end_date',
        TIMESTAMP='episode_start_datetime episode_end_datetime',
        VARCHAR='episode_source_value',
    ),
    'cdm.episode_event': columns(
        BIGINT='episode_id event_id',
        INTEGER='episode_event_field_concept_id',
    ),
    'cdm.fact_relationship': columns(
        INTEGER='domain_concept_id_1 domain_concept_id_2 relationship_concept_id',
        BIGINT='fact_id_1 fact_id_2',
    ),
    'cdm.location': columns(
        BIGINT='location_id',
        VARCHAR='address_1 address_2 city state zip county location_source_value country_source_value',
        INTEGER='country_concept_id',
        DOUBLE='latitude longitude',
    ),
    'cdm.measurement': columns(
        BIGINT='measurement_id person_id provider_id visit_occurrence_id visit_detail_id measurement_event_id',
        INTEGER='measurement_concept_id measurement_type_concept_id operator_concept_id value_as_concept_id unit_concept_id measurement_source_concept_id unit_source_concept_id meas_event_field_concept_id',
        DATE='measurement_date',
        TIMESTAMP='measurement_datetime',
        VARCHAR='measurement_time measurement_source_value unit_source_value value_source_value',
        DOUBLE='value_as_number range_low range_high',
    ),
    'cdm.metadata': columns(
        BIGINT='metadata_id',
        INTEGER='metadata_concept_id metadata_type_concept_id value_as_concept_id',
        VARCHAR='name value_as_string',
        DOUBLE='value_as_number',
        DATE='metadata_date',
        TIMESTAMP='metadata_datetime',
    ),
    'cdm.note': columns(
        BIGINT='note_id person_id provider_id visit_occurrence_id visit_detail_id note_event_id',
        DATE='note_date',
        TIMESTAMP='note_datetime',
        INTEGER='note_type_concept_id note_class_concept_id encoding_concept_id language_concept_id note_event_field_concept_id',
        VARCHAR='note_title note_text note_source_value',
    ),
    'cdm.note_nlp': columns(
        BIGINT='note_nlp_id note_id',
        INTEGER='section_concept_id note_nlp_concept_id note_nlp_source_concept_id',
        VARCHAR='snippet offset lexical_variant nlp_system term_exists term_temporal term_modifiers',
        DATE='nlp_date',
        TIMESTAMP='nlp_datetime',
    ),
    'cdm.observation': columns(
        BIGINT='observation_id person_id provider_id visit_occurrence_id visit_detail_id observation_event_id',
        INTEGER='observation_concept_id observation_type_concept_id value_as_concept_id qualifier_concept_id unit_concept_id observation_source_concept_id obs_event_field_concept_id',
        DATE='observation_date',
        TIMESTAMP='observation_datetime',
        DOUBLE='value_as_number',
        VARCHAR='value_as_string observation_source_value unit_source_value qualifier_source_value value_source_value',
    ),
    'cdm.observation_period': columns(
        BIGINT='observation_period_id person_id',
        DATE='observation_period_start_date observation_period_end_date',
        INTEGER='period_type_concept_id',
    ),
    'cdm.payer_plan_period': columns(
        BIGINT='payer_plan_period_id person_id',
        DATE='payer_plan_period_start_date payer_plan_period_end_date',
        INTEGER='payer_concept_id payer_source_concept_id plan_concept_id plan_source_concept_id sponsor_concept_id sponsor_source_concept_id stop_reason_concept_id stop_reason_source_concept_id',
        VARCHAR='payer_source_value plan_source_value sponsor_source_value family_source_value stop_reason_source_value',
    ),
    'cdm.person': columns(
        BIGINT='person_id location_id provider_id care_site_id',
        INTEGER='gender_concept_id year_of_birth month_of_birth day_of_birth race_concept_id ethnicity_concept_id gender_source_concept_id race_source_concept_id ethnicity_source_concept_id',
        TIMESTAMP='birth_datetime',
        VARCHAR='person_source_value gender_source_value race_source_value ethnicity_source_value',
    ),
    'cdm.procedure_occurrence': columns(
        BIGINT='procedure_occurrence_id person_id provider_id visit_occurrence_id visit_detail_id',
        INTEGER='procedure_concept_id procedure_type_concept_id modifier_concept_id quantity procedure_source_concept_id',
        DATE='procedure_date procedure_end_date',
        TIMESTAMP='procedure_datetime procedure_end_datetime',
        VARCHAR='procedure_source_value modifier_source_value',
    ),
    'cdm.provider': columns(
        BIGINT='provider_id care_site_id',
        VARCHAR='provider_name npi dea provider_source_value specialty_source_value gender_source_value',
        INTEGER='specialty_concept_id year_of_birth gender_concept_id specialty_source_concept_id gender_source_concept_id',
    ),
    'cdm.specimen': columns(
        BIGINT='specimen_id person_id',
        INTEGER='specimen_concept_id specimen_type_concept_id unit_concept_id anatomic_site_concept_id disease_status_concept_id',
        DATE='specimen_date',
        TIMESTAMP='specimen_datetime',
        DOUBLE='quantity',
        VARCHAR='specimen_source_id specimen_source_value unit_source_value anatomic_site_source_value disease_status_source_value',
    ),
    'cdm.visit_detail': columns(
        BIGINT='visit_detail_id person_id provider_id care_site_id preceding_visit_detail_id parent_visit_detail_id visit_occurrence_id',
        INTEGER='visit_detail_concept_id visit_detail_type_concept_id admitted_from_concept_id discharged_to_concept_id visit_detail_source_concept_id',
        DATE='visit_detail_start_date visit_detail_end_date',
        TIMESTAMP='visit_detail_start_datetime visit_detail_end_datetime',
        VARCHAR='visit_detail_source_value admitted_from_source_value discharged_to_source_value',
    ),
    'cdm.visit_occurrence': columns(
        BIGINT='visit_occurrence_id person_id provider_id care_site_id preceding_visit_occurrence_id',
        INTEGER='visit_concept_id visit_type_concept_id visit_source_concept_id admitted_from_concept_id discharged_to_concept_id',
        DATE='visit_start_date visit_end_date',
        TIMESTAMP='visit_start_datetime visit_end_datetime',
        VARCHAR='visit_source_value admitted_from_source_value discharged_to_source_value',
    ),
    'cohort.cohort': columns(
        INTEGER='cohort_definition_id',
        BIGINT='subject_id',
        DATE='cohort_start_date cohort_end_date',
    ),
    'cohort.cohort_definition': columns(
        INTEGER='cohort_definition_id definition_type_concept_id subject_concept_id',
        VARCHAR='cohort_definition_name cohort_definition_description cohort_definition_syntax',
        DATE='cohort_initiation_date',
    ),
    'meta.cohort_null_dates': columns(
        INTEGER='cohort_definition_id',
        BIGINT='subject_id',
        DATE='original_cohort_start_date original_cohort_end_date replacement_cohort_start_date replacement_cohort_end_date',
    ),
    'meta.final_build_summary': columns(
        VARCHAR='metric value',
        TIMESTAMP_WITH_TIME_ZONE='generated_at',
    ),
    'meta.observation_period_null_dates': columns(
        BIGINT='observation_period_id person_id',
        DATE='original_observation_period_start_date original_observation_period_end_date replacement_observation_period_start_date replacement_observation_period_end_date',
    ),
    'meta.table_counts': columns(
        VARCHAR='table_schema table_name table_group',
        BIGINT='row_count',
        TIMESTAMP_WITH_TIME_ZONE='generated_at',
    ),
    'vocab.concept': columns(
        INTEGER='concept_id',
        VARCHAR='concept_name domain_id vocabulary_id concept_class_id standard_concept concept_code invalid_reason',
        DATE='valid_start_date valid_end_date',
    ),
    'vocab.concept_ancestor': columns(
        INTEGER='ancestor_concept_id descendant_concept_id min_levels_of_separation max_levels_of_separation',
    ),
    'vocab.concept_class': columns(
        VARCHAR='concept_class_id concept_class_name',
        INTEGER='concept_class_concept_id',
    ),
    'vocab.concept_relationship': columns(
        INTEGER='concept_id_1 concept_id_2',
        VARCHAR='relationship_id invalid_reason',
        DATE='valid_start_date valid_end_date',
    ),
    'vocab.concept_synonym': columns(
        INTEGER='concept_id language_concept_id',
        VARCHAR='concept_synonym_name',
    ),
    'vocab.domain': columns(
        VARCHAR='domain_id domain_name',
        INTEGER='domain_concept_id',
    ),
    'vocab.drug_strength': columns(
        INTEGER='drug_concept_id ingredient_concept_id amount_unit_concept_id numerator_unit_concept_id denominator_unit_concept_id box_size',
        DOUBLE='amount_value numerator_value denominator_value',
        DATE='valid_start_date valid_end_date',
        VARCHAR='invalid_reason',
    ),
    'vocab.relationship': columns(
        VARCHAR='relationship_id relationship_name is_hierarchical defines_ancestry reverse_relationship_id',
        INTEGER='relationship_concept_id',
    ),
    'vocab.source_to_concept_map': columns(
        VARCHAR='source_code source_vocabulary_id source_code_description target_vocabulary_id invalid_reason',
        INTEGER='source_concept_id target_concept_id',
        DATE='valid_start_date valid_end_date',
    ),
    'vocab.vocabulary': columns(
        VARCHAR='vocabulary_id vocabulary_name vocabulary_reference vocabulary_version',
        INTEGER='vocabulary_concept_id',
    ),
}


BUILD_SCHEMAS = {name: dict(spec) for name, spec in FINAL_SCHEMAS.items() if name in (
    "cdm.person", "cdm.visit_occurrence", "cdm.condition_occurrence",
    "cdm.procedure_occurrence", "cdm.measurement", "cdm.drug_exposure",
    "cdm.device_exposure", "cdm.observation", "cdm.death", "cdm.episode", "cdm.episode_event",
)}
for name in ("production_id", "unit_concept_id", "unit_source_concept_id", "unit_source_value"):
    BUILD_SCHEMAS["cdm.device_exposure"].pop(name)
BUILD_SCHEMAS["meta.summary_stats"] = columns(
    VARCHAR="source_table",
    HUGEINT="total_source_rows emitted_rows standard_mapped_rows emitted_without_standard_concept_rows not_emitted_rows",
    DOUBLE="emitted_pct standard_mapped_pct not_emitted_pct",
)


DEDUP_SCHEMAS = {
    "dedup." + target: {name: "VARCHAR" for name in SCHEMAS[source]}
    for source, target in (
        ("encounter", "encounter_dedup"), ("lab_result", "lab_result_dedup"),
        ("vitals_signs", "vitals_dedup"), ("medication_drug", "medication_drug_dedup"),
        ("medication_ingredient", "medication_ingredient_dedup"),
        ("diagnosis", "diagnosis_dedup"), ("procedure", "procedure_dedup"),
    )
}
DEDUP_SCHEMAS["dedup.encounter_dedup"]["encounter_tmp_row_id"] = "BIGINT"
DEDUP_SCHEMAS["dedup.deduplication_validation_metrics"] = columns(
    VARCHAR="step metric", BIGINT="metric_value",
)


DUPCHECK_SCHEMAS = {"dupcheck." + name: {column: "VARCHAR" for column in SCHEMAS[name]}
    for name in ("encounter", "lab_result", "vitals_signs", "medication_drug",
                 "medication_ingredient", "diagnosis", "procedure")}
DUPCHECK_SCHEMAS.update({
    "dupcheck.type_1_duplicate_groups": columns(
        BIGINT="duplicate_group_id duplicate_group_row_count", VARCHAR="patient_id encounter_id start_date"),
    "dupcheck.type_2_duplicate_groups": columns(
        BIGINT="duplicate_group_id duplicate_group_row_count duplicate_group_distinct_encounter_id_count",
        VARCHAR="patient_id start_date"),
    "dupcheck.type_2_unique_duplicate_encounters": columns(
        BIGINT="duplicate_group_id", VARCHAR="patient_id encounter_id start_date"),
    "dupcheck.type_3_duplicate_groups": columns(
        BIGINT="duplicate_group_id duplicate_group_row_count duplicate_group_distinct_patient_id_count", VARCHAR="encounter_id"),
    "dupcheck.type_3_unique_encounters": columns(VARCHAR="patient_id encounter_id"),
    "dupcheck.summary_statistics": columns(
        VARCHAR="duplicate_definition", BIGINT="duplicate_group_count total_encounters",
        HUGEINT="duplicate_row_count", DOUBLE="duplicate_row_pct_of_total_encounters"),
})
for domain in ("lab", "vitals", "diagnosis", "procedure", "medication"):
    spec = columns(BIGINT="duplicate_group_id total_count date_matched_row_count raw_reference_count raw_date_matched_count",
                   VARCHAR="patient_id encounter_id start_date")
    presence = {"lab": "lab_result", "vitals": "vitals", "diagnosis": "diagnosis",
                "procedure": "procedure", "medication": "medication_drug medication_ingredient"}[domain]
    spec.update({name + "_has_rows": "BOOLEAN" for name in presence.split()})
    DUPCHECK_SCHEMAS["dupcheck.type_2_" + domain + "_counts"] = spec


# DQD CSV inference may encode flags as booleans or numeric 0/1 values.
# The remaining report columns and their values are checked against the CSV.
DQD_SCHEMA = {"checkId": "VARCHAR", **{name: ("BOOLEAN", "BIGINT", "DOUBLE")
    for name in ("failed", "passed", "isError", "notApplicable")}}


@dataclass(frozen=True)
class ArtifactSpec:
    name: str
    path: str
    kind: str
    columns: tuple = ()
    tables: tuple = ()
    table_schemas: dict = field(default_factory=dict)


@dataclass(frozen=True)
class StageContract:
    stage: str
    upstream: str | None
    inputs: tuple
    outputs: tuple
    settings: dict
    report_id: str | None = None
    version: int = CONTRACT_VERSION

    def to_dict(self):
        return asdict(self)


def require_stage(stage):
    if stage not in STAGES:
        raise WorkflowError(f"Unknown stage {stage!r}; choose from {', '.join(STAGES)}")
    return STAGES.index(stage)


def load_snapshot(path):
    import json

    try:
        snapshot = json.loads(Path(path).read_text(encoding="utf-8"))
    except (ValueError, OSError) as exc:
        raise WorkflowError(f"Cannot read configuration snapshot: {exc}") from exc
    if not isinstance(snapshot, dict):
        raise WorkflowError("Configuration snapshot must be an object")
    if snapshot.get("snapshot_version") != 1 or snapshot.get("config_version") != 1:
        raise WorkflowError("Unsupported configuration snapshot version")
    required = ("project_dir", "etl_dir", "sql_dir", "r_dir", "raw_dir", "vocab_dir",
                "dedup_csv_dir", "formatted_dir", "omop_dir", "dqd_output_dir", "state_dir")
    paths = snapshot.get("resolved", {})
    for key in required:
        if not isinstance(paths.get(key), str) or not Path(paths[key]).is_absolute():
            raise WorkflowError(f"Snapshot requires an absolute {key}")
    if not isinstance(snapshot.get("cdm_policies", {}).get("resolved"), dict):
        raise WorkflowError("Snapshot is missing resolved CDM policies")
    if any(type(snapshot["cdm_policies"]["resolved"].get(name)) is not bool for name in POLICY_IDS):
        raise WorkflowError("Snapshot requires all resolved CDM policy booleans")
    if not isinstance(snapshot.get("deduplication", {}).get("plan"), dict):
        raise WorkflowError("Snapshot is missing the deduplication plan")
    if not isinstance(snapshot.get("cohort", {}).get("resolved"), dict):
        raise WorkflowError("Snapshot is missing resolved cohort settings")
    executables = snapshot.get("machine", {}).get("resolved", {}).get("executables", {})
    if not isinstance(executables, dict) or not isinstance(executables.get("duckdb"), str) or not executables["duckdb"]:
        raise WorkflowError("Snapshot is missing the resolved DuckDB executable")
    return snapshot


def contract(snapshot, stage, report_id=None):
    """Describe work without reading any clinical file contents."""
    index = require_stage(stage)
    paths = snapshot["resolved"]
    policies = snapshot["cdm_policies"]["resolved"]

    def path(key, name):
        return str(Path(paths[key]) / name)

    def database(key, name, tables):
        schemas = {"DUPLICATE_CHECK": DUPCHECK_SCHEMAS, "DEDUPLICATION": DEDUP_SCHEMAS,
                   "BUILD_CDM": BUILD_SCHEMAS, "FINAL_OMOP_BUILD": FINAL_SCHEMAS,
                   "OMOP_DQD": {**FINAL_SCHEMAS, "dqd_results.dqdashboard_results": DQD_SCHEMA}}[stage]
        return ArtifactSpec(name, path(key, name), "duckdb", tables=tables,
                            table_schemas={table: schemas[table] for table in tables})

    settings = {"contract_version": CONTRACT_VERSION}
    if stage != "RAW_DEDUP":
        cumulative = set()
        for previous in STAGES[1:index + 1]:
            cumulative.update(STAGE_RULES.get(previous, ()))
        settings["policies"] = {POLICY_IDS[n - 1]: policies[POLICY_IDS[n - 1]]
                               for n in sorted(cumulative)}
    if index >= STAGES.index("DEDUPLICATION"):
        settings["deduplication"] = snapshot["deduplication"]["plan"]
    if index >= STAGES.index("FINAL_OMOP_BUILD"):
        settings["cohort"] = snapshot["cohort"]["resolved"]

    if stage == "RAW_DEDUP":
        inputs = tuple(str(p) for p in sorted(Path(paths["raw_dir"]).glob("*.csv")) if p.is_file())
        outputs = tuple(ArtifactSpec(Path(p).name, path("dedup_csv_dir", Path(p).name), "csv")
                        for p in inputs)
    elif stage == "FORMAT_TRINETX":
        inputs = tuple(path("dedup_csv_dir", name + ".csv") for name in FORMATTED_TABLES
                       if policies["include_oncology_and_genomics"] or name not in ONCOLOGY_TABLES)
        outputs = tuple(ArtifactSpec(name, path("formatted_dir", name + ".parquet"),
                                    "parquet", tuple(FORMATTED_COLUMNS[name].split()))
                        for name in FORMATTED_TABLES)
    elif stage == "DUPLICATE_CHECK":
        inputs = tuple(path("formatted_dir", name + ".parquet") for name in DUPCHECK_INPUTS)
        outputs = (
            database("formatted_dir", "trinetx_duplicate_check.duckdb", DUPCHECK_TABLES),
            ArtifactSpec("summary", path("formatted_dir", "trinetx_duplicate_summary.csv"), "csv",
                         ("duplicate_definition", "duplicate_group_count", "duplicate_row_count",
                          "total_encounters", "duplicate_row_pct_of_total_encounters")),
        )
    elif stage == "DEDUPLICATION":
        inputs = tuple(path("formatted_dir", name + ".parquet") for name in DUPCHECK_INPUTS)
        inputs += (path("formatted_dir", "trinetx_duplicate_check.duckdb"),)
        tables = tuple("dedup." + name for name in (
            "encounter_dedup", "lab_result_dedup", "vitals_dedup", "medication_drug_dedup",
            "medication_ingredient_dedup", "diagnosis_dedup", "procedure_dedup",
            "deduplication_validation_metrics"))
        outputs = (database("formatted_dir", "deduplication.duckdb", tables),)
    elif stage == "BUILD_CDM":
        inputs = (path("formatted_dir", "deduplication.duckdb"),)
        inputs += tuple(path("formatted_dir", name + ".parquet") for name in ("patient", *ONCOLOGY_TABLES))
        inputs += tuple(path("vocab_dir", name) for name in VOCAB_FILES)
        outputs = (database("omop_dir", "cdm_build.duckdb", CDM_BUILD_TABLES),)
    elif stage == "FINAL_OMOP_BUILD":
        inputs = (path("omop_dir", "cdm_build.duckdb"),)
        inputs += tuple(path("raw_dir", name) for name in METADATA_FILES)
        inputs += tuple(path("vocab_dir", name) for name in VOCAB_FILES)
        outputs = (database("omop_dir", "Trinetx_OMOP_final.duckdb", FINAL_TABLES),)
    else:
        if not report_id or any(c not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-" for c in report_id):
            raise WorkflowError("OMOP_DQD requires an explicit report ID containing letters, digits, '_' or '-'")
        inputs = (path("omop_dir", "Trinetx_OMOP_final.duckdb"),)
        outputs = (
            database("omop_dir", "Trinetx_OMOP_final.duckdb", FINAL_TABLES + ("dqd_results.dqdashboard_results",)),
            ArtifactSpec("dqd_json", path("dqd_output_dir", f"dqd_results_{report_id}.json"), "json"),
            ArtifactSpec("dqd_csv", path("dqd_output_dir", f"dqd_results_{report_id}.csv"), "csv"),
        )
    version = 2 if any(spec.kind == "duckdb" for spec in outputs) else CONTRACT_VERSION
    settings["contract_version"] = version
    return StageContract(stage, STAGES[index - 1] if index else None, inputs, outputs,
                         settings, report_id, version)


def code_dependencies(snapshot, stage):
    """Track output-producing code; control changes do not invalidate ETL outputs."""
    require_stage(stage)
    paths = snapshot["resolved"]
    project = Path(paths["project_dir"])
    sql_names = {
        "FORMAT_TRINETX": "format_trinetx",
        "DUPLICATE_CHECK": "trinetx_duplicate_check",
        "DEDUPLICATION": "trinetx_deduplication",
        "BUILD_CDM": "build_cdm",
        "FINAL_OMOP_BUILD": "final_omop_build",
    }
    helper = {"RAW_DEDUP": "dedup_trinetx.sh",
              "OMOP_DQD": "run_omop_data_quality_check.sh"}.get(stage, "run_duckdb.sh")
    files = [project / "main.nf", Path(paths["etl_dir"]) / helper]
    if stage in sql_names:
        files += [Path(paths["sql_dir"]) / (sql_names[stage] + ".sql")]
        files += list((project / "etl_sql_renderer").glob("*.py"))
        # The renderer CLI imports these policy/schema helpers at startup.
        files += [project / "etl_config_resolver" / name
                  for name in ("__init__.py", "cohort.py", "validation.py")]
        files += list((project / "etl_config_resolver/deduplication").glob("*.py"))
        renderer = {"FORMAT_TRINETX": "format", "DUPLICATE_CHECK": "duplicate_check",
                    "DEDUPLICATION": "deduplication", "BUILD_CDM": "build_cdm",
                    "FINAL_OMOP_BUILD": "final_omop_build"}[stage]
        files.append(project / "etl_sql_renderer/renderers" / (renderer + ".py"))
    if stage == "OMOP_DQD":
        files.append(Path(paths["r_dir"]) / "omop_data_quality_check.R")
        files.append(project / "etl_workflow" / "artifacts.py")
    if STAGES.index(stage) >= STAGES.index("DEDUPLICATION"):
        files += list((project / "etl_config_resolver/deduplication").glob("*.py"))
    if stage == "FINAL_OMOP_BUILD":
        files.append(project / "etl_config_resolver/cohort.py")
    for path in sorted(set(files)):
        if not path.is_file():
            raise WorkflowError(f"Missing stage code: {path}")
    return tuple(str(p) for p in sorted(set(files)))
