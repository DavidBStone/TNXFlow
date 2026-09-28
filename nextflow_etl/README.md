# TriNetX Nextflow ETL

Edit the four fixed configuration files at the repository root, then launch through
the wrapper:

- `paths.yaml`: input, output, workflow, log, and scratch locations.
- `machine.yaml`: CPU, memory, spill, worker, and executable settings.
- `cdm_policies.yaml`: supported CDM transformation rules.
- `deduplication_policy.yaml`: encounter duplicate actions and Type 1 priority.

```bash
./nextflow_etl/bin/run_nextflow.sh              # plan (default)
./nextflow_etl/bin/run_nextflow.sh --mode execute --until DUPLICATE_CHECK
# Review <formatted_dir>/trinetx_duplicate_summary.csv; edit policy if needed.
./nextflow_etl/bin/run_nextflow.sh --mode execute
./nextflow_etl/bin/run_nextflow.sh --mode execute --until BUILD_CDM
./nextflow_etl/bin/run_nextflow.sh --mode accept --steps RAW_DEDUP --reason "Explanation"
```

Stages: `RAW_DEDUP`, `FORMAT_TRINETX`, `DUPLICATE_CHECK`, `DEDUPLICATION`,
`BUILD_CDM`, `FINAL_OMOP_BUILD`, `OMOP_DQD`.
`--steps` selects stages for manual acceptance; execution uses `--until`.
Acceptance retains the existing state-helper requirements and failure handling.
The duplicate report is a detection summary, not a removal estimate; Type 1/2/3
groups can overlap. A later invocation freezes any policy edits in a new snapshot.
No special acceptance command is needed for a policy change.

## Paths and startup

The only user path configuration is repository-root `paths.yaml`. It resolves 18
directory settings with `config_version: 1`. Source paths, `output_root`, and
`temp_dir` resolve relative to the original launch directory. Relative output
children resolve against their logical parent: regular outputs against
`output_root`, DQD against `omop_dir`, and state/work/cache/log children against
`nextflow_dir`. Consequently, changing `output_root` relocates the default output
tree. Use an absolute child path to place that child outside its parent.

The YAML source defaults match this checkout: orchestration is in `nextflow_etl/`,
while wrappers, SQL, and R are at the repository root. The future `bin/sql/R`
layout requires updating those four source entries after moving the files.
`project_dir` must identify the workflow that belongs to the launcher.

The launcher rejects path flags, `-params-file`, `-c`, `-C`, `-profile`, and
`-w`/`-work-dir`. Old `directory-paths.yaml` examples are no longer launch inputs.
It pins its own Nextflow configuration; launch-directory and user configuration
files cannot silently change the run. Use the launcher rather than `nextflow run`
directly. Automatic `-resume` and custom stage freshness handling remain enabled.

Before Nextflow starts, `bin/etl_preflight.sh` calls the shared `etl_config`
Python package. Install the repository package into the pipeline Python environment
(`python3 -m pip install .`); it declares the PyYAML dependency and requires Python
3.10+. Preflight rejects duplicate/unknown keys, invalid values, missing source
files/directories, unsafe overlaps (including symlink aliases), and unwritable
destination ancestors. It does not read clinical file contents.

Each successful preflight creates a unique read-only snapshot:

```text
<nextflow_dir>/runs/<run_id>/config.resolved.json
```

The snapshot records all four supplied configurations, resolved settings, action
plans, provenance, and normalized stage fingerprints. Nextflow and its engine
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

The [policy file](../deduplication_policy.yaml) documents every supported action.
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
See [deduplication_logic.md](../deduplication_logic.md) for the exact actions and
dependencies.

## Current preflight scope

Preflight validates all four fixed YAML files, resolves paths and machine resources,
checks the configured executables and the Python/YAML prerequisite, and writes one
immutable snapshot only after configuration succeeds. It checks source-file and
destination-path prerequisites without reading clinical contents. Full clinical
and vocabulary inventories and downstream package checks remain the relevant
stage's responsibility; preflight is not a trial ETL run.
