# TNXFlow: A Nextflow pipeline for converting TriNetX EHR exports to OMOP CDM in DuckDB

**TNXFlow** is a Nextflow pipeline that converts authorized, patient-level TriNetX 
electronic health record exports into a single local DuckDB database in the OMOP 
Common Data Model (CDM) format. It detects and resolves duplicate encounters using 
configurable rules, maps clinical and oncology records using OHDSI vocabularies,
and runs the OHDSI Data Quality Dashboard. Researchers can use the resulting database
to query longitudinal patient records, work with cohorts, and reuse analyses written for OMOP.

`bin/MAIN_launch_etl.sh` launches the complete workflow in `main.nf`.
Configuration YAMLs are in `config/`; shell wrappers, SQL templates, and R code
are in `bin/`, `sql/`, and `R/`. The Python packages `etl_config_resolver/` and
`etl_sql_renderer/` are at the repository root, alongside `pyproject.toml`.
Documentation belongs in `docs/`. Local software caches in `nextflow_home/` and
development files in `working/` are excluded from Git.

## Software and data requirements

Use Linux. Install system tools through your package manager. Set executable
locations in `config/machine.yaml` and data locations in `config/paths.yaml`.

**Bash:** Version 5.x is recommended. The scripts use arrays, `wait -n`, and
`mapfile -d`. Download: https://www.gnu.org/software/bash/

**Nextflow:** Version 25.04 or later is required. The configuration uses the
`env()` function. This launcher defaults to offline mode, so use Nextflow's
standalone `-dist` release. Download and install: https://www.nextflow.io/docs/latest/install.html

**Java:** Install a JDK version supported by your Nextflow release. Java 17 or
21 LTS is recommended; configure R's `rJava` package to use the same JDK.
Eclipse Temurin downloads: https://adoptium.net/temurin/releases/

**DuckDB command-line program:** The current development configuration uses
version 1.4.4. The R DuckDB engine must support the same database format.
Download: https://duckdb.org/docs/stable/installation/

**Python:** Version 3.10 or later, with `pip` and `venv`, is required. The
`pyproject.toml` file declares PyYAML 6.x as a dependency; installation steps
are below. Download: https://www.python.org/downloads/

**R and Rscript:** R 4.2 or later is needed for the current R DuckDB package.
Install the DatabaseConnector, DataQualityDashboard, and duckdb R packages with
their dependencies. Start with the OHDSI R setup guide:
https://ohdsi.github.io/Hades/rSetup.html
Download R: https://cran.r-project.org/
Download DatabaseConnector: https://CRAN.R-project.org/package=DatabaseConnector
Download DataQualityDashboard: https://CRAN.R-project.org/package=DataQualityDashboard
Download the R DuckDB package: https://CRAN.R-project.org/package=duckdb

DuckDB and R package version ranges have not yet been validated across releases.
Linux source installations may need build tools and system libraries required by
the R packages. DatabaseConnector may download DuckDB's ICU extension; prepare
it in the R engine's extension directory before an offline DQD run.

**GNU utilities:** Install GNU Coreutils, Findutils, Grep, awk, and GNU time.
The scripts use GNU options including `sort --parallel`, `find -printf`, and
`stat -c`. Download pages:
Coreutils: https://www.gnu.org/software/coreutils/
Findutils: https://www.gnu.org/software/findutils/
Grep: https://www.gnu.org/software/grep/
GNU awk: https://www.gnu.org/software/gawk/
GNU time: https://www.gnu.org/software/time/



### Python setup

From the repository root, create an environment and install the project:

```bash
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install .
```

`pip install .` reads `pyproject.toml`, installs `etl_config_resolver`, `etl_sql_renderer`,
and the declared PyYAML dependency. Activate this environment before each launch.
Reinstall with `python3 -m pip install .` after updating this checkout to include
the renamed packages in your environment.
Set the Python executable in `config/machine.yaml` to `python3` if this environment is
on `PATH`, or to the full path of the environment's Python.

### Data requirements

**TriNetX raw export:** Obtain an authorized CSV export through your institution's
TriNetX access: https://trinetx.com/. Set `raw_dir` to the extracted directory.
Required core files are `patient.csv`, `encounter.csv`, `diagnosis.csv`,
`procedure.csv`, `lab_result.csv`, `vitals_signs.csv`, `medication_drug.csv`, and
`medication_ingredient.csv`. The default oncology/genomics policy also requires
`chemo_lines.csv`, `genomic.csv`, `oncology_treatment.csv`, `tumor.csv`, and
`tumor_properties.csv`. Retain `patient_cohort.csv`, `cohort_details.csv`,
`dataset_details.csv`, `manifest.csv`, and `readme.txt`. Files must match this
ETL's expected column schemas; a counts-only cohort report is insufficient.

**Athena vocabularies:** Create an Athena account and download a full OMOP v5
vocabulary package that covers your source code systems: https://athena.ohdsi.org/
Download instructions: https://github.com/OHDSI/Athena/wiki/Download-Vocabularies
Follow CPT4 setup and licensing steps when applicable. Set `vocab_dir` to the
extracted directory containing `CONCEPT.csv`, `CONCEPT_CPT4.csv`,
`CONCEPT_ANCESTOR.csv`, `CONCEPT_CLASS.csv`, `CONCEPT_RELATIONSHIP.csv`,
`CONCEPT_SYNONYM.csv`, `DOMAIN.csv`, `DRUG_STRENGTH.csv`, `RELATIONSHIP.csv`,
and `VOCABULARY.csv`.

**Licensing:** these links direct users to upstream providers; third-party
software and data retain their own licenses. Software dependencies use open-source
licenses, including Apache for Nextflow and OHDSI packages, MIT for DuckDB and
PyYAML, PSF for Python, GPL for GNU tools and R, and GPLv2 with the Classpath
Exception for Temurin. Athena vocabulary licenses and institutional TriNetX data
agreements apply separately. See the public TriNetX terms at
https://trinetx.com/trust-center/terms-of-use/. Download links do not grant
permission to redistribute vocabularies or patient exports.

## Configure and run

From the repository root, edit the four fixed configuration files in `config/`,
then launch through `bin/MAIN_launch_etl.sh`:

- `config/paths.yaml`: input, output, workflow, log, and scratch locations.
- `config/machine.yaml`: CPU, memory, spill, worker, and executable settings.
- `config/cdm_policies.yaml`: supported CDM transformation rules.
- `config/deduplication_policy.yaml`: encounter duplicate actions and Type 1 priority.

An optional `config/cohort.yaml` configures cohort dates; see below.

```bash
./bin/MAIN_launch_etl.sh              # plan (default)
./bin/MAIN_launch_etl.sh --mode execute --until DUPLICATE_CHECK
# Review <formatted_dir>/trinetx_duplicate_summary.csv; edit policy if needed.
./bin/MAIN_launch_etl.sh --mode execute
./bin/MAIN_launch_etl.sh --mode execute --until BUILD_CDM
./bin/MAIN_launch_etl.sh --mode accept --steps RAW_DEDUP --reason "Explanation"
```

The launcher has three modes. `plan` (the default) reports stage status without
running ETL stages. `execute` runs stages that need work in order; `--until`
includes the named stage and stops there. `accept` records stages named by
`--steps` as manually accepted without running them and requires `--reason`.

Stages: `RAW_DEDUP`, `FORMAT_TRINETX`, `DUPLICATE_CHECK`, `DEDUPLICATION`,
`BUILD_CDM`, `FINAL_OMOP_BUILD`, `OMOP_DQD`.
Acceptance retains the existing state-helper requirements and failure handling.
The duplicate report is a detection summary, not a removal estimate; Type 1/2/3
groups can overlap. A later invocation freezes any policy edits in a new snapshot.
No special acceptance command is needed for a policy change.

## Paths and startup

The only user path configuration is `config/paths.yaml`. It resolves 18
directory settings with `config_version: 1`. Source paths, `output_root`, and
`temp_dir` resolve relative to the original launch directory. Relative output
children resolve against their logical parent: regular outputs against
`output_root`, DQD against `omop_dir`, and state/work/cache/log children against
`nextflow_dir`. Consequently, changing `output_root` relocates the default output
tree. Use an absolute child path to place that child outside its parent.

The YAML source defaults match the repository layout: `project_dir` is `.`,
`etl_dir` is `./bin`, `sql_dir` is `./sql`, and `r_dir` is `./R`. Python packages
remain at the repository root. `project_dir` must identify the workflow that
belongs to the launcher. Moving a YAML file does not change relative-path
resolution; launch from the repository root when using these defaults.

The launcher rejects path flags, `-params-file`, `-c`, `-C`, `-profile`, and
`-w`/`-work-dir`. Old `directory-paths.yaml` examples are no longer launch inputs.
It pins its own Nextflow configuration; launch-directory and user configuration
files cannot silently change the run. Use the launcher rather than `nextflow run`
directly. Automatic `-resume` and custom stage freshness handling remain enabled.

Before Nextflow starts, `bin/etl_preflight.sh` calls the shared `etl_config_resolver`
Python package. Install the repository package into the pipeline Python environment
(`python3 -m pip install .`); it declares the PyYAML dependency and requires Python
3.10+. Preflight rejects duplicate/unknown keys, invalid values, missing source
files/directories, unsafe overlaps (including symlink aliases), and unwritable
destination ancestors. It does not read clinical file contents.

Each successful preflight creates a unique read-only snapshot:

```text
<nextflow_dir>/runs/<run_id>/config.resolved.json
```

The snapshot records the four required configurations, optional cohort settings,
resolved settings, action plans, provenance, and normalized stage fingerprints.
Nextflow and its engine
work/cache/log directories use the same snapshot. Editing YAML after preflight
does not change an active run. Each new invocation, including resume/plan/accept,
validates the current YAML and creates a new snapshot. Existing stage-specific
fingerprints determine whether completed outputs may be reused. Changes to
deduplication actions or ranking invalidate `DEDUPLICATION` and downstream
stages; CDM rules 7/8 also enter that stage's survivor-selection fingerprint.
Comments and key order do not change those fingerprints.

Bootstrap uses a small temporary protocol file beneath `TMPDIR` (default `/tmp`)
before configured paths are available; it is removed on success or failure.
Stage temporary data uses `temp_dir`. Snapshots are retained with run provenance.

## Deduplication policy

The [policy file](config/deduplication_policy.yaml) documents every supported action.
Defaults resolve Type 1 duplicates, reassign Type 2 same-date candidates, re-date
off-date candidates, remove truly unlinked Type 2 encounters, and reassign Type 3
cross-patient ID collisions. Users may reorder Type 1's nine visit types. Setting
`enabled: false` copies formatted encounters and the six supported domain tables
through the same deduplication output contracts; it does not bypass `RAW_DEDUP` or
normal OMOP visit-ID assignment. Retained duplicate rows can increase visit counts.

The duplicate check exports `trinetx_duplicate_summary.csv` beside its database in
the resolved `formatted_dir`. Type 3 work is skipped when no collisions exist.
When it does run, each domain is written once with the composed Type 3 and Type 2
identity maps. Null-`unique_id` medication rows count as evidence, while raw row
references govern encounter-removal safety. The downstream CDM gives every
surviving visit row a unique numeric `visit_occurrence_id`; patient and source
encounter ID select candidate visits, with event dates resolving ambiguous matches.

## Current preflight scope

Preflight validates the four required YAML files and optional `config/cohort.yaml`,
resolves paths and machine resources,
checks the configured executables and the Python/YAML prerequisite, and writes one
immutable snapshot only after configuration succeeds. It checks source-file and
destination-path prerequisites without reading clinical contents. Full clinical
and vocabulary inventories and downstream package checks remain the relevant
stage's responsibility; preflight is not a trial ETL run.

## Optional cohort dates

The four existing configuration files remain required.
An optional `config/cohort.yaml` supplies cohort date selectors. Edit
[Sample_cohort.yaml](config/Sample_cohort.yaml) and save it as `config/cohort.yaml` IF you
decide to use it for your ETL. The sample file is not read by the pipeline and
its non-COVID examples must be adapted to your exported cohorts and codes.

If `config/cohort.yaml` is absent, each exported member's existing observation-period
start and end dates supply the cohort interval. The same default applies to
exported cohorts without configured blocks; `blocks: []` uses it for all cohorts.
This interval represents inferred record coverage for a member selected by
TriNetX, rather than when the original query criteria became satisfied.
Unusable dates are audited in `meta.cohort_null_dates` and the corresponding
membership is excluded. Missing cohort dates do not remove persons or clinical
records.

The file contains `config_version: 1` and `blocks`. Each block contains exactly
`cohort_number`, `table`, `field`, and a nonempty `values` list. Cohort numbers
are positive integers from `cohort_details.csv`; unknown numbers fail during
final packaging. Tables refer to the `cdm` schema copied from `cdm_build.duckdb`.
Supported fields and fixed event-date columns are:

| Table | Date column | Exact-match fields |
|---|---|---|
| `condition_occurrence` | `condition_start_date` | `condition_concept_id`, `condition_source_value` |
| `procedure_occurrence` | `procedure_date` | `procedure_concept_id`, `procedure_source_value` |
| `drug_exposure` | `drug_exposure_start_date` | `drug_concept_id`, `drug_source_value` |
| `measurement` | `measurement_date` | `measurement_concept_id`, `measurement_source_value`, `value_as_concept_id`, `value_source_value`, `value_as_number` |
| `observation` | `observation_date` | `observation_concept_id`, `observation_source_value`, `value_as_concept_id`, `value_as_string`, `value_as_number` |

Concept IDs are positive YAML integers, numeric result values are finite YAML
numbers, and text values are nonempty strings matched exactly. Quote source-code
strings and preserve the code-system prefix stored by the ETL. Unknown keys,
unsupported table/field combinations, or malformed configuration fail in preflight.
Values and blocks for the same cohort are OR alternatives. The first matching
event date becomes both cohort start and end. A configured cohort with no
matching usable event date is audited and excluded without falling back to
observation-period dates. Blocks do not express AND conditions across fields,
numeric ranges, or the full original TriNetX query. Separate test-code and
positive-result blocks mean either matches; they do not require a positive
result for that particular test.

Membership comes from `patient_cohort.csv` and surviving OMOP persons. One shared
`cohort.cohort_definition` table holds a definition per exported cohort number;
one shared `cohort.cohort` table holds their memberships. A person can belong to
several cohorts while sharing the same clinical records. Configuration edits
affect final packaging and DQD, and are frozen in the existing run snapshot.
Comments, block/value order, and duplicate alternatives do not invalidate outputs;
an absent file and `blocks: []` are equivalent. Defaults add no clinical-table
scan; configured selectors scan only their selected tables, once per table.
Names come from `cohort_details.csv`; the full README is retained as dataset-level
provenance in the `readme_text` entry of `cdm.metadata`.

The active `config/cohort.yaml` is local and excluded from version control. Delete it
to enable the general default, or use `blocks: []`.

## License

This project is licensed under the MIT License.
See the [LICENSE](LICENSE) file for details.
