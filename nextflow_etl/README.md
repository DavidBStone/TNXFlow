# TriNetX Nextflow ETL

Launch from the repository root after editing the fixed root `paths.yaml`:

```bash
./nextflow_etl/bin/run_nextflow.sh              # plan (default)
./nextflow_etl/bin/run_nextflow.sh --mode execute
./nextflow_etl/bin/run_nextflow.sh --mode execute --until BUILD_CDM
./nextflow_etl/bin/run_nextflow.sh --mode accept --steps RAW_DEDUP --reason "Explanation"
```

Stages: `RAW_DEDUP`, `FORMAT_TRINETX`, `DUPLICATE_CHECK`, `DEDUPLICATION`,
`BUILD_CDM`, `FINAL_OMOP_BUILD`, `OMOP_DQD`.
`--steps` selects stages for manual acceptance; execution uses `--until`.
Acceptance retains the existing state-helper requirements and failure handling.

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
<nextflow_dir>/runs/<run_id>/paths.resolved.json
```

The snapshot records original values, absolute resolved paths, configuration
version, provenance, and a normalized fingerprint. Nextflow and its engine
work/cache/log directories use the same snapshot. Editing YAML after preflight
does not change an active run. Each new invocation, including resume/plan/accept,
validates the current YAML and creates a new snapshot. Existing stage-specific
path fingerprints still determine whether completed outputs may be reused;
comments and key order do not change those fingerprints.

Bootstrap uses a small temporary protocol file beneath `TMPDIR` (default `/tmp`)
before configured paths are available; it is removed on success or failure.
Stage temporary data uses `temp_dir`. Snapshots are retained with run provenance.

## Current preflight scope

Implemented: path schema, path resolution, source-file checks, destination checks,
Python/YAML availability, and snapshot generation. Missing inputs stop `plan` as
well as execution, before Nextflow launches.

Not yet implemented: full software/package/version checks, required clinical and
vocabulary filename inventories, machine.yaml resource resolution, and OHDSI or
deduplication policy validation.
The existing DuckDB setting and wrapper resource defaults remain in effect until
machine configuration integration. Do not interpret path preflight as complete
ETL readiness validation.
