#!/usr/bin/env nextflow

nextflow.enable.dsl = 2

def stageNames() {
    ['RAW_DEDUP', 'FORMAT_TRINETX', 'DUPLICATE_CHECK', 'DEDUPLICATION',
     'BUILD_CDM', 'FINAL_OMOP_BUILD', 'OMOP_DQD']
}

def readJson(path) {
    new groovy.json.JsonSlurperClassic().parseText(new File(path.toString()).text)
}

def shellQuote(value) {
    if (value == null || value.toString().contains('\u0000'))
        throw new IllegalArgumentException('Cannot quote a null argument or NUL character')
    "'" + value.toString().replace("'", "'\"'\"'") + "'"
}

def validateRunOptions() {
    def allowed = ['mode', 'steps', 'until', 'reason']
    def unknown = params.keySet().findAll { !(it in allowed) }
    if (unknown) throw new IllegalArgumentException("Unsupported options: ${unknown.join(', ')}. Use the launcher and configuration YAMLs.")
    if (allowed.any { params[it] == null || !(params[it] instanceof CharSequence) })
        throw new IllegalArgumentException('Run options must be strings')
    def mode = params.mode.toString()
    def until = params.until.toString().trim()
    def reason = params.reason.toString().trim()
    def steps = params.steps.toString().trim() ? params.steps.toString().split(',', -1).collect { it.trim() } : []
    if (!(mode in ['plan', 'execute', 'accept']))
        throw new IllegalArgumentException('Use --mode plan, execute, or accept')
    if (steps.any { !(it in stageNames()) } || steps.unique(false).size() != steps.size())
        throw new IllegalArgumentException('--steps must list distinct valid stage names')
    if (steps && mode != 'accept')
        throw new IllegalArgumentException('--steps requires --mode accept; use --until for execute')
    if (until && (mode != 'execute' || !(until in stageNames())))
        throw new IllegalArgumentException('--until requires --mode execute and a valid stage')
    if (mode == 'accept' && (!steps || !reason))
        throw new IllegalArgumentException('Acceptance requires --steps and a nonempty --reason')
    [mode: mode, steps: stageNames().findAll { it in steps }, until: until, reason: reason]
}

def loadSnapshot() {
    def location = System.getenv('ETL_CONFIG_SNAPSHOT')
    if (!location) throw new IllegalArgumentException('Missing preflight snapshot. Use bin/MAIN_launch_etl.sh.')
    def snapshot = readJson(location)
    if (snapshot.snapshot_version != 1 || snapshot.config_version != 1 || !snapshot.run_id ||
        snapshot.task_settings_version != 1 || !(snapshot.task_settings instanceof Map) ||
        snapshot.machine?.resolved?.task_settings_version != 1 ||
        !(snapshot.cdm_policies?.stage_fingerprints instanceof Map) ||
        !(snapshot.deduplication?.plan instanceof Map) ||
        snapshot.cohort?.resolved?.config_version != 1 || !(snapshot.cohort.resolved.blocks instanceof List))
        throw new IllegalArgumentException('Snapshot is incomplete or uses unsupported task settings; rerun preflight')
    def paths = snapshot.resolved
    def requiredPaths = ['project_dir', 'etl_dir', 'sql_dir', 'r_dir', 'raw_dir', 'vocab_dir',
        'dedup_csv_dir', 'formatted_dir', 'omop_dir', 'dqd_output_dir', 'state_dir', 'logs_dir', 'temp_dir']
    if (!(paths instanceof Map) || requiredPaths.any { !(paths[it] instanceof String) || !new File(paths[it]).isAbsolute() })
        throw new IllegalArgumentException('Snapshot requires absolute source, output, log, and scratch paths')
    if (new File(paths.project_dir).canonicalPath != projectDir.toFile().canonicalPath)
        throw new IllegalArgumentException('Snapshot project_dir must match this workflow checkout')
    def machine = snapshot.machine.resolved
    if (!(machine.resources.cpus instanceof Number) || machine.resources.cpus < 1 ||
        !(machine.resources.memory instanceof Number) || machine.resources.memory < 1)
        throw new IllegalArgumentException('Snapshot requires positive executor CPU and memory budgets')
    if (System.getenv('ETL_NXF_CPUS') != machine.resources.cpus.toString() ||
        System.getenv('ETL_NXF_MEMORY_BYTES') != machine.resources.memory.toString() ||
        System.getenv('ETL_NXF_BASH') != machine.executables.bash)
        throw new IllegalArgumentException('Executor environment does not match the snapshot; rerun the launcher')
    stageNames().each { stage ->
        def phases = snapshot.task_settings[stage]
        if (!(phases instanceof Map) || !phases)
            throw new IllegalArgumentException("Snapshot has no worker settings for ${stage}")
        phases.each { phase, spec ->
            if (!(spec.allocation instanceof Map) || !(spec.task_input instanceof Map) ||
                !(spec.fingerprint ==~ /[a-f0-9]{64}/) ||
                ['cpus', 'memory', 'memory_headroom', 'max_forks'].any { !(spec.allocation[it] instanceof Number) || spec.allocation[it] < 1 } ||
                spec.task_input.stage != stage || spec.task_input.phase != phase)
                throw new IllegalArgumentException("Invalid snapshot worker specification: ${stage}.${phase}")
        }
    }
    [snapshot: new File(location).absolutePath, run_id: snapshot.run_id,
     paths: paths, machine: machine, policies: snapshot.cdm_policies.resolved,
     cohort: snapshot.cohort.resolved, deduplication_plan: snapshot.deduplication.plan,
     task_settings: snapshot.task_settings,
     policy_fingerprints: snapshot.cdm_policies.stage_fingerprints,
     deduplication_fingerprints: snapshot.deduplication.stage_fingerprints,
     cohort_fingerprints: snapshot.cohort.stage_fingerprints]
}

def stageEnabled(stage, options) {
    !options.until || stageNames().indexOf(stage) <= stageNames().indexOf(options.until)
}

def stageSettings(context, stage) {
    if (!(stage in stageNames())) throw new IllegalArgumentException("Unknown stage ${stage}")
    [stage: stage, policies: context.policy_fingerprints[stage],
     deduplication: context.deduplication_fingerprints[stage], cohort: context.cohort_fingerprints[stage]]
}

def workerSettings(context, stage, phase) {
    def spec = context.task_settings[stage]?.get(phase)
    if (!spec) throw new IllegalArgumentException("Missing worker settings: ${stage}.${phase}")
    spec.allocation
}

// Cached workers receive this stable value and explicit files/code, never context.
// Allocation and maxForks stay in scheduler configuration, outside task inputs.
def workerSpec(context, stage, phase) {
    workerSettings(context, stage, phase)
    def spec = context.task_settings[stage][phase]
    def worker = [stage: stage, phase: phase, settings: spec.task_input, fingerprint: spec.fingerprint]
    // Nextflow hashes the process body, but helper-function edits also need to
    // invalidate cached commands. Pass their stable rendered fragments explicitly.
    if (stage in ['RAW_DEDUP', 'FORMAT_TRINETX', 'DUPLICATE_CHECK', 'DEDUPLICATION', 'BUILD_CDM']) {
        def environment = stage == 'RAW_DEDUP' ? workerEnvironment(worker) : duckdbEnvironment(worker)
        def prefix = stage == 'RAW_DEDUP' ? '' : rendererCommand(worker,
            stage == 'FORMAT_TRINETX' ? 'format' : (stage == 'DEDUPLICATION' ? 'deduplication' :
                (stage == 'BUILD_CDM' ? 'build-cdm' : 'duplicate-check')), [:])
        worker.execution = [environment: environment, renderer_prefix: prefix]
    }
    worker
}

def controlCommand(context, command, arguments = [:]) {
    def argv = [context.machine.executables.python, '-m', 'etl_workflow',
                '--snapshot', context.snapshot, command]
    arguments.each { key, value -> argv.addAll(['--' + key.replace('_', '-'), value.toString()]) }
    'env PYTHONPATH=' + shellQuote(context.paths.project_dir) + ' ' + argv.collect { shellQuote(it) }.join(' ')
}

def sourceMapping(names, outputs) {
    def files = outputs instanceof Collection ? outputs : [outputs]
    if (!(names instanceof List) || names.size() != files.size() || !names ||
        names.unique(false).size() != names.size())
        throw new IllegalArgumentException('Stage completion requires distinct artifact names paired with every output file')
    [names, files].transpose().collectEntries { name, path -> [(name): path.toString()] }
}

def registerWork(worker, payloads) {
    'env PYTHONPATH="$ETL_PROJECT_DIR" ' + shellQuote(worker.settings.executables.python) +
        ' -m etl_workflow --snapshot "$ETL_CONFIG_SNAPSHOT" register-work --stage ' +
        shellQuote(worker.stage) + ' --task "$PWD" --payloads ' +
        payloads.collect { shellQuote(it) }.join(' ') + ' > /dev/null'
}

// Read operational roots at task runtime: launch IDs and log/scratch locations
// must not become inputs to otherwise reusable computational workers.
def workerEnvironment(worker) {
    def settings = worker.settings
    def roots = 'import json,os,shlex; p=json.load(open(os.environ["ETL_CONFIG_SNAPSHOT"]))["resolved"]; print("export TEMP_BASE="+shlex.quote(p["temp_dir"])); print("export LOG_DIR="+shlex.quote(p["logs_dir"])); print("export ETL_PROJECT_DIR="+shlex.quote(p["project_dir"]))'
    """
    set -euo pipefail
    runtime_env=\$(${shellQuote(settings.executables.python)} -c ${shellQuote(roots)})
    eval "\$runtime_env"
    export NUMACTL=${shellQuote(settings.numa.mode == 'interleave' ? '1' : '0')}
    export NUMACTL_BIN=${shellQuote(settings.executables.numactl)}
    export NUMA_NODES=${shellQuote(settings.numa.nodes.join(','))}
    ${copyEnvironment(worker)}
    """
}

def copyEnvironment(worker) {
    def check = 'import os,shutil,sys; from pathlib import Path; source=Path(sys.argv[1]).resolve(); target=Path(sys.argv[2]).resolve(); size=sum(Path(base,name).stat().st_size for base,_,names in os.walk(source) for name in names) if source.is_dir() else source.stat().st_size; directory=target.parent; free=shutil.disk_usage(directory).free; sys.exit("Insufficient copy space: required="+str(size)+" available="+str(free)) if size>free else None'
    """
    copy_artifact() {
        local source=\$1 target=\$2
        local -a recursive=()
        [[ "\${3:-0}" != 1 ]] || recursive=(-R)
        if ! cp "\${recursive[@]}" --reflink=always -- "\$source" "\$target" 2>/dev/null; then
            ${shellQuote(worker.settings.executables.python)} -c ${shellQuote(check)} "\$source" "\$target"
            cp "\${recursive[@]}" --reflink=never -- "\$source" "\$target"
        fi
    }
    """
}

def duckdbEnvironment(worker) {
    """
    ${workerEnvironment(worker)}
    export DUCKDB_BIN=${shellQuote(worker.settings.executables.duckdb)}
    export LOG_DUCKDB_OUTPUT=${shellQuote(worker.settings.parameters.log_duckdb_output == false ? '0' : '1')}
    export PYTHONPATH="\$PWD/code"
    export PYTHONDONTWRITEBYTECODE=1
    mkdir -p -- "\$TEMP_BASE"
    spill=\$(mktemp -d "\$TEMP_BASE/etl_sql.XXXXXXXX")
    trap 'status=\$?; trap - EXIT; rm -rf -- "\$spill"; exit "\$status"' EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM
    trap 'exit 129' HUP
    """
}

def rendererCommand(worker, command, arguments) {
    if (worker.execution?.renderer_prefix) {
        def args = []
        arguments.each { key, value -> args.addAll(['--' + key.replace('_', '-'), value]) }
        return worker.execution.renderer_prefix + ' ' + args.collect { shellQuote(it) }.join(' ')
    }
    def argv = [worker.settings.executables.python, '-m', 'etl_sql_renderer', command,
                '--threads', worker.settings.threads, '--memory-limit', worker.settings.engine_memory.toString() + 'B',
                '--max-temp-size', worker.settings.spill_limit.toString() + 'B']
    arguments.each { key, value -> argv.addAll(['--' + key.replace('_', '-'), value]) }
    argv.collect { shellQuote(it) }.join(' ') + ' --temp-dir "$spill"'
}

// This barrier checks the entire expected set, independent of task finish order.
def completionBundle(stage, gate, rows) {
    def decision = readJson(gate)
    def expected = decision.contract.outputs.collect { it.name }.sort()
    def names = rows.collect { it[0] }
    if (decision.stage != stage || decision.action != 'run' || !expected ||
        names.unique(false).size() != names.size() || names.sort(false) != expected)
        throw new IllegalArgumentException("${stage}: workers did not return the complete distinct output set")
    def ordered = rows.sort(false) { it[0] }
    tuple(stage, gate, ordered.collect { it[0] }, ordered.collect { it[1] })
}

def reusedTableRows(gate) {
    readJson(gate).reused_artifacts.values().collect { entry -> tuple(entry.name, file(entry.path)) }
}

def sqlWorkerCode(context, template) {
    [template: file(context.paths.sql_dir + '/' + template),
     helper: file(context.paths.etl_dir + '/run_duckdb.sh'),
     base: files(context.paths.project_dir + '/etl_sql_renderer/*.py'),
     modules: files(context.paths.project_dir + '/etl_sql_renderer/renderers/*.py'),
     resolver: ['__init__.py', 'cohort.py', 'validation.py'].collect { file(context.paths.project_dir + '/etl_config_resolver/' + it) },
     policy: files(context.paths.project_dir + '/etl_config_resolver/deduplication/*.py')]
}

def dedupCode(context) { sqlWorkerCode(context, 'trinetx_deduplication.sql') }
def cdmCode(context) { sqlWorkerCode(context, 'build_cdm.sql') }

def countWaveBundle(previous, wave, rows) {
    def expected = previous.execution.run_count_workers ? wave : []
    def names = rows.collect { it[0] }
    if (names.unique(false).size() != names.size() || names.sort(false) != expected.sort(false))
        throw new IllegalArgumentException('Deduplication count wave returned an incomplete or duplicate output set')
    [execution: previous.execution, counts: previous.counts + rows.sort(false) { it[0] }]
}

def dedupPhaseActive(phase, execution) {
    phase == 'prep' || (phase == 'type3_map' ? execution.type_3_reassign :
        (phase == 'consolidate' ? !execution.bypass : !execution.bypass && execution.type_2_counts))
}

def dedupDomains() {
    ['procedure', 'medication_drug', 'diagnosis', 'vitals', 'lab_result', 'medication_ingredient']
}

def domainBundle(previous, expected, rows) {
    def names = rows.collect { it[0] }
    if (names.unique(false).size() != names.size() || names.sort(false) != expected.sort(false))
        throw new IllegalArgumentException('Deduplication domain group returned an incomplete or duplicate output set')
    [execution: previous.execution, assembly: previous.assembly,
     domains: (previous.domains ?: []) + rows.sort(false) { it[0] }]
}

def cdmBatchFolders() {
    ['condition', 'procedure', 'measurement/lab_result', 'measurement/vitals_signs',
     'measurement/diagnosis', 'measurement/procedure', 'measurement/tumor',
     'measurement/tumor_properties', 'measurement/genomic', 'drug/medication_drug',
     'drug/medication_ingredient', 'drug/procedure', 'drug/oncology_treatment', 'device',
     'observation/diagnosis', 'observation/procedure', 'observation/oncology_treatment',
     'observation/genomic', 'observation/lab_result', 'episode_candidates']
}

def cdmMetaFolders() {
    ['batch_source_row_counts', 'batch_emitted_row_counts', 'batch_standard_mapped_row_counts']
}

def cdmBatchBundle(previous, count, rows) {
    def ids = rows.collect { it[0] }
    if (ids.unique(false).size() != count || ids.sort(false) != (0..<count).toList())
        throw new IllegalArgumentException('CDM batches did not return every distinct configured batch ID')
    previous + [batch_roots: rows.sort(false) { it[0] }.collect { it[1] }, sources: []]
}

def cdmChunkKey(chunk) { (chunk.source_table ?: '') + ':' + chunk.chunk_id }

def cdmPlan(path) {
    def rows = readJson(path)
    if (!(rows instanceof List)) throw new IllegalArgumentException('CDM chunk plan must be a list')
    def nextId = 1L
    rows.each { row ->
        def integers = ['chunk_id', 'row_count', 'id_start', 'id_end', 'min_person_id', 'max_person_id']
        if (!(row instanceof Map) || !(row.source_table instanceof String) ||
            !integers.every { field -> row[field] instanceof Integer || row[field] instanceof Long } ||
            row.chunk_id < 0 || row.row_count < 1 ||
            row.id_start != nextId || row.id_end - row.id_start + 1 != row.row_count ||
            row.min_person_id < 1 || row.max_person_id < row.min_person_id)
            throw new IllegalArgumentException('Invalid CDM chunk bounds, counts or allocated ID range')
        nextId = row.id_end + 1
    }
    def keys = rows.collect { cdmChunkKey(it) }
    if (keys.unique(false).size() != keys.size()) throw new IllegalArgumentException('Duplicate CDM chunk key')
    rows
}

def cdmChunkBundle(previous, rows) {
    def expected = cdmPlan(previous.plan).collect { cdmChunkKey(it) }
    def keys = rows.collect { it[0] }
    if (keys.unique(false).size() != keys.size() || keys.sort(false) != expected.sort(false))
        throw new IllegalArgumentException('CDM domain did not return its complete distinct chunk set')
    previous + [fragments: [previous.seeds] + rows.sort(false) { it[0] }.collect { it[1] }]
}

def recordInvocationFailure(context, exitStatus, errorMessage) {
    def status = exitStatus instanceof Number && exitStatus != 0 ? exitStatus.intValue() : 1
    def match = (errorMessage ?: '') =~ /(?i)process(?: >)?\s*['`]([^'`]+)['`]/
    def taskName = match.find() ? match.group(1) : 'Nextflow runtime'
    def argv = [context.machine.executables.python, '-m', 'etl_workflow', '--snapshot', context.snapshot,
        'fail-active', '--run-id', context.run_id, '--reason', 'Nextflow execution failed',
        '--exit-status', status.toString(), '--task', taskName]
    try {
        def builder = new ProcessBuilder(argv.collect { it.toString() })
        builder.environment().put('PYTHONPATH', context.paths.project_dir.toString())
        builder.redirectErrorStream(true)
        def recorder = builder.start()
        recorder.outputStream.close()
        def report = recorder.inputStream.getText('UTF-8')
        if (recorder.waitFor() != 0) log.error "Could not record stage failure: ${report.trim()}"
    } catch (Exception exc) {
        log.error "Could not launch stage failure recorder: ${exc.message}"
    }
}

process PLAN_STATE {
    label 'etl_control'
    tag 'plan'

    input:
    val context

    output:
    path 'plan.json'

    script:
    """
    ${controlCommand(context, 'plan', [output: 'plan.json'])}
    """
}

process ACCEPT_STATE {
    label 'etl_control'
    tag 'accept'

    input:
    val context
    val options

    output:
    path 'acceptance.json'

    script:
    """
    ${controlCommand(context, 'accept-sequence', [stages: options.steps.join(','), run_id: context.run_id, reason: options.reason, output: 'acceptance.json'])}
    """
}

process STAGE_GATE {
    label 'etl_control'
    tag stage

    input:
    val context
    val stage
    path upstream_manifest, stageAs: 'upstream/*'

    output:
    path 'gate.json', emit: decision
    path 'published.json', optional: true, emit: reused

    script:
    def arguments = [stage: stage, run_id: context.run_id, upstream: upstream_manifest,
                     output: 'gate.json', reuse_output: 'published.json']
    if (stage == 'OMOP_DQD') arguments.report_id = 'dqd_' + context.run_id.replaceAll(/[^A-Za-z0-9_-]/, '_')
    """
    ${controlCommand(context, 'gate', arguments)}
    """
}

process STAGE_COMPLETE {
    label 'etl_control'
    tag stage

    input:
    val context
    tuple val(stage), path(gate_file), val(artifact_names), path(worker_outputs, stageAs: 'worker??/*')

    output:
    path 'published.json'

    script:
    def sources = groovy.json.JsonOutput.toJson(sourceMapping(artifact_names, worker_outputs))
    """
    printf '%s\\n' ${shellQuote(sources)} > sources.json
    ${controlCommand(context, 'finish-gate', [gate: gate_file, sources: 'sources.json', output: 'published.json'])}
    """
}

process RAW_DEDUP_FILE {
    label 'etl_worker'
    tag name

    input:
    val worker
    tuple val(name), path(input_csv, stageAs: 'input/*')
    path helper

    output:
    tuple val(name), path("out/${name}")

    script:
    """
    ${worker.execution.environment}
    ${registerWork(worker, ['out'])}
    export SORT_MEM=${shellQuote(worker.settings.engine_memory.toString() + 'b')}
    export SORT_BIN=${shellQuote(worker.settings.executables.sort)}
    export PARALLEL=${shellQuote(worker.settings.threads)}
    export SORT_SPILL_ALLOWANCE_BYTES=${shellQuote(worker.settings.spill_limit)}
    ${shellQuote(worker.settings.executables.bash)} ${shellQuote(helper)} ${shellQuote(input_csv)} ${shellQuote('out/' + name)}
    """
}

process FORMAT_TABLE {
    label 'etl_worker'
    tag table

    input:
    val worker
    tuple val(table), path(csv_inputs, stageAs: 'input/*')
    path template
    path helper
    path renderer_base, stageAs: 'code/etl_sql_renderer/*'
    path renderer_modules, stageAs: 'code/etl_sql_renderer/renderers/*'
    path resolver_base, stageAs: 'code/etl_config_resolver/*'
    path resolver_policy, stageAs: 'code/etl_config_resolver/deduplication/*'

    output:
    tuple val(table), path("${table}.parquet")

    script:
    def csv = csv_inputs instanceof Collection ? (csv_inputs ? csv_inputs[0] : 'unused.csv') : csv_inputs
    def policies = groovy.json.JsonOutput.toJson(worker.settings.policies)
    """
    ${worker.execution.environment}
    ${registerWork(worker, [table + '.parquet'])}
    ${rendererCommand(worker, 'format', [template: template, output: 'rendered.sql', table: table,
        csv: csv, parquet_output: table + '.parquet', cdm_policies_json: policies])}
    ${shellQuote(worker.settings.executables.bash)} ${shellQuote(helper)} ':memory:' rendered.sql
    """
}

process DUPCHECK_DETECT {
    label 'etl_worker'
    tag 'detect'

    input:
    val worker
    tuple val(tnx_dir), path(parquets, stageAs: 'input/*')
    path template
    path helper
    path renderer_base, stageAs: 'code/etl_sql_renderer/*'
    path renderer_modules, stageAs: 'code/etl_sql_renderer/renderers/*'
    path resolver_base, stageAs: 'code/etl_config_resolver/*'
    path resolver_policy, stageAs: 'code/etl_config_resolver/deduplication/*'

    output:
    tuple path('detection.duckdb'), path('findings.json')

    script:
    """
    ${worker.execution.environment}
    ${registerWork(worker, ['detection.duckdb'])}
    ${rendererCommand(worker, 'duplicate-check', [template: template, output: 'rendered.sql',
        phase: 'detect', tnx_dir: tnx_dir, summary_csv: 'unused.csv'])}
    ${shellQuote(worker.settings.executables.bash)} ${shellQuote(helper)} detection.duckdb rendered.sql
    "\$DUCKDB_BIN" -unsigned -readonly -batch -json detection.duckdb -c \
      'SELECT COUNT(*)::BIGINT AS type_3_group_count FROM dupcheck.type_3_duplicate_groups' > findings.json
    """
}

process DUPCHECK_REPORT {
    label 'etl_worker'
    tag 'report'

    input:
    val worker
    tuple val(tnx_dir), path(parquets, stageAs: 'input/*')
    tuple path(detection_db, stageAs: 'detection/*'), path(findings, stageAs: 'detection/*')
    path template
    path helper
    path renderer_base, stageAs: 'code/etl_sql_renderer/*'
    path renderer_modules, stageAs: 'code/etl_sql_renderer/renderers/*'
    path resolver_base, stageAs: 'code/etl_config_resolver/*'
    path resolver_policy, stageAs: 'code/etl_config_resolver/deduplication/*'

    output:
    tuple val('trinetx_duplicate_check.duckdb'), path('trinetx_duplicate_check.duckdb'), emit: database
    tuple val('summary'), path('trinetx_duplicate_summary.csv'), emit: summary

    script:
    def countReader = 'import json,sys; rows=json.load(open(sys.argv[1])); assert isinstance(rows,list) and len(rows)==1; count=rows[0]["type_3_group_count"]; assert type(count) is int and count>=0; print(count)'
    """
    ${worker.execution.environment}
    ${registerWork(worker, ['trinetx_duplicate_check.duckdb', 'trinetx_duplicate_summary.csv'])}
    # Never mutate the cached detection artifact or a published database.
    copy_artifact ${shellQuote(detection_db)} trinetx_duplicate_check.duckdb
    type_3_count=\$(${shellQuote(worker.settings.executables.python)} -c ${shellQuote(countReader)} ${shellQuote(findings)})
    patient_aware=()
    if (( type_3_count > 0 )); then patient_aware=(--patient-aware); fi
    ${rendererCommand(worker, 'duplicate-check', [template: template, output: 'rendered.sql',
        phase: 'counts', tnx_dir: tnx_dir, summary_csv: 'trinetx_duplicate_summary.csv'])} "\${patient_aware[@]}"
    ${shellQuote(worker.settings.executables.bash)} ${shellQuote(helper)} trinetx_duplicate_check.duckdb rendered.sql
    """
}

process DEDUP_RESOLVE {
    label 'etl_worker'
    tag 'execution plan'
    input:
    val worker
    path duplicate_check
    path resolver_base, stageAs: 'code/etl_config_resolver/*'
    path resolver_policy, stageAs: 'code/etl_config_resolver/deduplication/*'
    output:
    path 'execution.json'
    script:
    def query = "SET threads=${worker.settings.threads}; SET memory_limit='${worker.settings.engine_memory}B'; SELECT (SELECT COUNT(*) FROM dupcheck.type_3_duplicate_groups) AS type_3_groups, (SELECT COUNT(*) FROM dupcheck.type_2_unique_duplicate_encounters) AS type_2_candidates;"
    def resolve = 'import json,sys; from etl_config_resolver.deduplication.plan import resolve_execution; f=json.load(open(sys.argv[1]))[0]; print(json.dumps(resolve_execution(json.loads(sys.argv[2]), f["type_3_groups"], f["type_2_candidates"]),sort_keys=True))'
    """
    ${worker.execution.environment}
    "\$DUCKDB_BIN" -unsigned -readonly -batch -json ${shellQuote(duplicate_check)} -c ${shellQuote(query)} > findings.json
    ${shellQuote(worker.settings.executables.python)} -c ${shellQuote(resolve)} findings.json ${shellQuote(groovy.json.JsonOutput.toJson(worker.settings.deduplication_plan))} > execution.json
    """
}

process DEDUP_COUNT_DOMAIN {
    label 'etl_worker'
    tag worker.settings.parameters.domain
    input:
    tuple val(worker), val(execution), val(tnx_dir), path(duplicate_check), path(parquets, stageAs: 'input/*')
    path template
    path helper
    path renderer_base, stageAs: 'code/etl_sql_renderer/*'
    path renderer_modules, stageAs: 'code/etl_sql_renderer/renderers/*'
    path resolver_base, stageAs: 'code/etl_config_resolver/*'
    path resolver_policy, stageAs: 'code/etl_config_resolver/deduplication/*'
    output:
    tuple val(worker.settings.parameters.domain), path('counts.duckdb')
    script:
    """
    ${worker.execution.environment}
    ${registerWork(worker, ['counts.duckdb'])}
    ${rendererCommand(worker, 'deduplication', [template: template, output: 'rendered.sql', phase: 'count_domain',
        tnx_dir: tnx_dir, duplicate_check_db: duplicate_check, duplicate_count_domain: worker.settings.parameters.domain,
        execution_plan_json: groovy.json.JsonOutput.toJson(execution)])}
    ${shellQuote(worker.settings.executables.bash)} ${shellQuote(helper)} counts.duckdb rendered.sql
    """
}

workflow DEDUP_COUNT_GROUP {
    take:
    context
    wave
    previous
    main:
    def sources = [lab: ['lab_result'], procedure: ['procedure'], diagnosis: ['diagnosis'],
                   vitals: ['vitals_signs'], medication: ['medication_drug', 'medication_ingredient']]
    def code = dedupCode(context)
    jobs = previous.flatMap { bundle ->
        (bundle.execution.run_count_workers ? wave : []).collect { name ->
            tuple(workerSpec(context, 'DEDUPLICATION', 'count_' + name), bundle.execution,
                context.paths.formatted_dir, file(context.paths.formatted_dir + '/trinetx_duplicate_check.duckdb'),
                sources[name].collect { file(context.paths.formatted_dir + '/' + it + '.parquet') })
        }
    }
    DEDUP_COUNT_DOMAIN(jobs, code.template, code.helper, code.base, code.modules, code.resolver, code.policy)
    gathered = DEDUP_COUNT_DOMAIN.out.toList().map { rows -> [rows: rows] }
    completed = previous.combine(gathered).map { bundle, group -> countWaveBundle(bundle, wave, group.rows) }
    emit:
    counts = completed
}

workflow DEDUP_COUNT_WAVE_1 {
    take: context; wave; previous
    main: DEDUP_COUNT_GROUP(context, wave, previous)
    emit: counts = DEDUP_COUNT_GROUP.out.counts
}
workflow DEDUP_COUNT_WAVE_2 {
    take: context; wave; previous
    main: DEDUP_COUNT_GROUP(context, wave, previous)
    emit: counts = DEDUP_COUNT_GROUP.out.counts
}
workflow DEDUP_COUNT_WAVE_3 {
    take: context; wave; previous
    main: DEDUP_COUNT_GROUP(context, wave, previous)
    emit: counts = DEDUP_COUNT_GROUP.out.counts
}
workflow DEDUP_COUNT_WAVE_4 {
    take: context; wave; previous
    main: DEDUP_COUNT_GROUP(context, wave, previous)
    emit: counts = DEDUP_COUNT_GROUP.out.counts
}
workflow DEDUP_COUNT_WAVE_5 {
    take: context; wave; previous
    main: DEDUP_COUNT_GROUP(context, wave, previous)
    emit: counts = DEDUP_COUNT_GROUP.out.counts
}

process DEDUP_STAGE_JOB {
    label 'etl_worker'
    // Each job copies its inputs and retains an immutable private snapshot.
    maxForks 1
    tag worker.phase
    input:
    tuple val(worker), val(execution), val(tnx_dir), path(duplicate_check), path(parquets, stageAs: 'input/*'), val(count_names), path(count_dbs, stageAs: 'counts/count??.duckdb'), path(previous, stageAs: 'prior/*')
    path template
    path helper
    path renderer_base, stageAs: 'code/etl_sql_renderer/*'
    path renderer_modules, stageAs: 'code/etl_sql_renderer/renderers/*'
    path resolver_base, stageAs: 'code/etl_config_resolver/*'
    path resolver_policy, stageAs: 'code/etl_config_resolver/deduplication/*'
    output:
    path 'state'
    script:
    def prior = previous instanceof Collection ? (previous ? previous[0] : null) : previous
    def phase = worker.phase
    def args = [template: template, output: 'rendered.sql', phase: phase, tnx_dir: tnx_dir,
        duplicate_check_db: duplicate_check, stage_db: 'state/stage.duckdb',
        execution_plan_json: groovy.json.JsonOutput.toJson(execution)]
    def counts = count_dbs instanceof Collection ? count_dbs : [count_dbs]
    if (count_names.size() != counts.size() || count_names.unique(false).size() != count_names.size())
        throw new IllegalArgumentException('Every count database must have one distinct domain name')
    [count_names, counts].transpose().each { name, path -> args[name + '_count_db'] = path }
    def copy = prior ? 'copy_artifact ' + shellQuote(prior.toString() + '/.') + ' state/ 1' : ':'
    def database = phase in ['type3_map', 'consolidate'] ? 'state/stage.duckdb' : 'state/work.duckdb'
    def refine = 'import json,sys; p=json.loads(sys.argv[1]); f=json.load(open(sys.argv[2]))[0]; n=f["redate_candidates"]; assert type(n) is int and n>=0; p["collect_redate_extrema"]=p["collect_redate_extrema"] and n>0; print(json.dumps(p,sort_keys=True))'
    def findings = phase == 'type2_map' ? """
        "\$DUCKDB_BIN" -unsigned -readonly -batch -json state/stage.duckdb -c 'SELECT COUNT(*) AS redate_candidates FROM mapstage.redate_candidates' > findings.json
        ${shellQuote(worker.settings.executables.python)} -c ${shellQuote(refine)} ${shellQuote(groovy.json.JsonOutput.toJson(execution))} findings.json > state/execution.json
    """ : 'printf \'%s\\n\' ' + shellQuote(groovy.json.JsonOutput.toJson(execution)) + ' > state/execution.json'
    """
    ${worker.execution.environment}
    ${registerWork(worker, ['state'])}
    mkdir state
    ${copy}
    ${rendererCommand(worker, 'deduplication', args)}
    ${shellQuote(worker.settings.executables.bash)} ${shellQuote(helper)} ${shellQuote(database)} rendered.sql
    ${findings}
    """
}

workflow DEDUP_PHASE {
    take:
    context
    phase
    previous
    main:
    selected = previous.filter { dedupPhaseActive(phase, it.execution) }
    skipped = previous.filter { !dedupPhaseActive(phase, it.execution) }
    def code = dedupCode(context)
    jobs = selected.map { bundle ->
        tuple(workerSpec(context, 'DEDUPLICATION', phase), bundle.execution, context.paths.formatted_dir,
            file(context.paths.formatted_dir + '/trinetx_duplicate_check.duckdb'),
            ['encounter', 'lab_result', 'vitals_signs', 'medication_drug', 'medication_ingredient', 'diagnosis', 'procedure'].collect { file(context.paths.formatted_dir + '/' + it + '.parquet') },
            bundle.counts.collect { it[0] }, bundle.counts.collect { it[1] }, bundle.assembly ? [bundle.assembly] : [])
    }
    DEDUP_STAGE_JOB(jobs, code.template, code.helper, code.base, code.modules, code.resolver, code.policy)
    completed = selected.combine(DEDUP_STAGE_JOB.out).map { bundle, assembly ->
        [execution: readJson(assembly.resolve('execution.json')), counts: bundle.counts, assembly: assembly]
    }
    emit:
    prepared = skipped.mix(completed)
}

workflow DEDUP_TYPE3_MAP {
    take: context; previous
    main: DEDUP_PHASE(context, 'type3_map', previous)
    emit: prepared = DEDUP_PHASE.out.prepared
}
workflow DEDUP_CONSOLIDATE {
    take: context; previous
    main: DEDUP_PHASE(context, 'consolidate', previous)
    emit: prepared = DEDUP_PHASE.out.prepared
}
workflow DEDUP_PREP {
    take: context; previous
    main: DEDUP_PHASE(context, 'prep', previous)
    emit: prepared = DEDUP_PHASE.out.prepared
}
workflow DEDUP_TYPE2_MAP {
    take: context; previous
    main: DEDUP_PHASE(context, 'type2_map', previous)
    emit: prepared = DEDUP_PHASE.out.prepared
}

process DEDUP_DOMAIN {
    label 'etl_worker'
    tag domain
    input:
    tuple val(worker), val(domain), val(execution), val(tnx_dir), path(parquet, stageAs: 'input/*'), path(mapping_db, stageAs: 'maps/*')
    path template
    path helper
    path renderer_base, stageAs: 'code/etl_sql_renderer/*'
    path renderer_modules, stageAs: 'code/etl_sql_renderer/renderers/*'
    path resolver_base, stageAs: 'code/etl_config_resolver/*'
    path resolver_policy, stageAs: 'code/etl_config_resolver/deduplication/*'
    output:
    tuple val(domain), path("${domain}.duckdb")
    script:
    def maps = mapping_db instanceof Collection ? (mapping_db ? mapping_db[0] : 'unused.duckdb') : mapping_db
    """
    ${worker.execution.environment}
    ${registerWork(worker, [domain + '.duckdb'])}
    ${rendererCommand(worker, 'deduplication', [template: template, output: 'rendered.sql', phase: 'domain',
        domain: domain, tnx_dir: tnx_dir, stage_db: maps, execution_plan_json: groovy.json.JsonOutput.toJson(execution)])}
    ${shellQuote(worker.settings.executables.bash)} ${shellQuote(helper)} ${shellQuote(domain + '.duckdb')} rendered.sql
    """
}

workflow DEDUP_DOMAIN_GROUP {
    take:
    context
    phase
    domains
    previous
    main:
    def code = dedupCode(context)
    jobs = previous.flatMap { bundle ->
        domains.collect { domain ->
            def source = domain == 'vitals' ? 'vitals_signs' : domain
            tuple(workerSpec(context, 'DEDUPLICATION', phase), domain, bundle.execution,
                context.paths.formatted_dir, file(context.paths.formatted_dir + '/' + source + '.parquet'),
                bundle.execution.bypass ? [] : [bundle.assembly.resolve('stage.duckdb')])
        }
    }
    DEDUP_DOMAIN(jobs, code.template, code.helper, code.base, code.modules, code.resolver, code.policy)
    gathered = DEDUP_DOMAIN.out.toList().map { rows -> [rows: rows] }
    completed = previous.combine(gathered).map { bundle, group -> domainBundle(bundle, domains, group.rows) }
    emit:
    ready = completed
}

workflow DEDUP_SMALL_DOMAINS {
    take: context; previous
    main: DEDUP_DOMAIN_GROUP(context, 'small_domain', ['procedure', 'medication_drug', 'diagnosis', 'vitals'], previous)
    emit: ready = DEDUP_DOMAIN_GROUP.out.ready
}
workflow DEDUP_LAB {
    take: context; previous
    main: DEDUP_DOMAIN_GROUP(context, 'large_domain', ['lab_result'], previous)
    emit: ready = DEDUP_DOMAIN_GROUP.out.ready
}
workflow DEDUP_INGREDIENT {
    take: context; previous
    main: DEDUP_DOMAIN_GROUP(context, 'large_domain', ['medication_ingredient'], previous)
    emit: ready = DEDUP_DOMAIN_GROUP.out.ready
}

process DEDUP_MERGE {
    label 'etl_worker'
    label 'etl_mutation'
    tag 'merge all domains'
    input:
    val worker
    tuple val(execution), path(previous, stageAs: 'prior/*'), val(domain_names), path(domain_dbs, stageAs: 'domains/domain??.duckdb')
    path template
    path helper
    path renderer_base, stageAs: 'code/etl_sql_renderer/*'
    path renderer_modules, stageAs: 'code/etl_sql_renderer/renderers/*'
    path resolver_base, stageAs: 'code/etl_config_resolver/*'
    path resolver_policy, stageAs: 'code/etl_config_resolver/deduplication/*'
    output:
    path 'state'
    script:
    def sources = sourceMapping(domain_names, domain_dbs)
    if (domain_names.sort(false) != dedupDomains().sort(false))
        throw new IllegalArgumentException('Merge requires the complete set of six domain databases')
    """
    ${worker.execution.environment}
    ${registerWork(worker, ['state'])}
    mkdir state
    copy_artifact ${shellQuote(previous.toString() + '/.')} state/ 1
    ${rendererCommand(worker, 'deduplication', [template: template, output: 'rendered.sql', phase: 'merge',
        execution_plan_json: groovy.json.JsonOutput.toJson(execution),
        domain_databases_json: groovy.json.JsonOutput.toJson(sources)])}
    ${shellQuote(worker.settings.executables.bash)} ${shellQuote(helper)} state/work.duckdb rendered.sql
    """
}

process DEDUP_FINALIZE {
    label 'etl_worker'
    label 'etl_mutation'
    tag 'finalize'
    input:
    val worker
    tuple val(execution), path(previous, stageAs: 'prior/*')
    path template
    path helper
    path renderer_base, stageAs: 'code/etl_sql_renderer/*'
    path renderer_modules, stageAs: 'code/etl_sql_renderer/renderers/*'
    path resolver_base, stageAs: 'code/etl_config_resolver/*'
    path resolver_policy, stageAs: 'code/etl_config_resolver/deduplication/*'
    output:
    tuple val('deduplication.duckdb'), path('deduplication.duckdb')
    script:
    """
    ${worker.execution.environment}
    ${registerWork(worker, ['state', 'deduplication.duckdb'])}
    mkdir state
    copy_artifact ${shellQuote(previous.toString() + '/.')} state/ 1
    ${rendererCommand(worker, 'deduplication', [template: template, output: 'rendered.sql', phase: 'finalize',
        stage_db: 'state/stage.duckdb', execution_plan_json: groovy.json.JsonOutput.toJson(execution)])}
    ${shellQuote(worker.settings.executables.bash)} ${shellQuote(helper)} state/work.duckdb rendered.sql
    mv -- state/work.duckdb deduplication.duckdb
    """
}

def cdmPhaseOrder() {
    ['prep', 'partition', 'merge_batch_meta', 'condition_plan', 'condition_assemble',
     'procedure_plan', 'procedure_assemble', 'measurement_plan', 'measurement_assemble',
     'drug_plan', 'drug_assemble', 'device', 'observation_plan', 'observation_assemble', 'finalize_tail']
}

def cdmPhaseNeeded(phase, bundle) {
    def order = cdmPhaseOrder()
    if (!(phase in order) || (bundle.checkpoint_phase && !(bundle.checkpoint_phase in order)))
        throw new IllegalArgumentException('Unknown CDM checkpoint phase')
    order.indexOf(phase) > (bundle.checkpoint_phase ? order.indexOf(bundle.checkpoint_phase) : -1)
}

def cdmBundle(document) {
    def bundle = document.bundle + [checkpoint_phase: document.phase]
    ['assembly', 'partition', 'batches', 'plan', 'seeds'].each { key ->
        if (bundle[key]) bundle[key] = file(bundle[key])
    }
    ['sources', 'batch_roots', 'fragments'].each { key ->
        if (bundle[key] != null) bundle[key] = bundle[key].collect { file(it) }
    }
    bundle
}

def cdmBundleJson(bundle) {
    def paths = bundle + [:]
    ['assembly', 'partition', 'batches', 'plan', 'seeds'].each { key ->
        if (paths[key]) paths[key] = paths[key].toString()
    }
    ['sources', 'batch_roots', 'fragments'].each { key ->
        if (paths[key] != null) paths[key] = paths[key].collect { it.toString() }
    }
    groovy.json.JsonOutput.toJson(paths)
}

process CDM_RESUME {
    label 'etl_control'
    tag 'checkpoint continuation'
    input:
    val context
    path gate_file
    output:
    path 'bundle.json'
    script:
    """
    ${controlCommand(context, 'cdm-resume', [stage: 'BUILD_CDM', gate: gate_file, output: 'bundle.json'])}
    """
}

process CDM_CHECKPOINT {
    label 'etl_control'
    tag phase
    input:
    val context
    tuple val(phase), val(bundle)
    output:
    path 'checkpoint.json'
    script:
    """
    printf '%s\\n' ${shellQuote(cdmBundleJson(bundle))} > bundle.json
    ${controlCommand(context, 'cdm-checkpoint', [stage: 'BUILD_CDM', phase: phase, bundle: 'bundle.json', output: 'checkpoint.json'])}
    """
}

process CDM_STAGE_JOB {
    label 'etl_worker'
    // Each job copies its inputs and retains an immutable private snapshot.
    maxForks 1
    tag worker.phase
    input:
    tuple val(worker), val(locations), path(previous, stageAs: 'prior/*'), path(source_files, stageAs: 'sources/source??/*'), path(batch_roots, stageAs: 'batch_inputs/batch??'), path(fragments, stageAs: 'chunk_inputs/chunk??')
    path template
    path helper
    path renderer_base, stageAs: 'code/etl_sql_renderer/*'
    path renderer_modules, stageAs: 'code/etl_sql_renderer/renderers/*'
    path resolver_base, stageAs: 'code/etl_config_resolver/*'
    path resolver_policy, stageAs: 'code/etl_config_resolver/deduplication/*'
    output:
    path 'state', emit: assembly
    path 'partitions.duckdb', optional: true, emit: partitions
    path 'batch_exports', optional: true, emit: batch_exports
    path 'plan.json', optional: true, emit: plan
    path 'plan_fragments', optional: true, emit: seeds
    script:
    def prior = previous instanceof Collection ? (previous ? previous[0] : null) : previous
    def args = [template: template, output: 'rendered.sql', phase: worker.phase,
        cdm_policies_json: groovy.json.JsonOutput.toJson(worker.settings.policies),
        tnx_dir: locations.tnx_dir, source_db: locations.source_db, vocab_dir: locations.vocab_dir,
        partition_db: 'partitions.duckdb']
    if (worker.settings.parameters.batch_count) args.batch_count = worker.settings.parameters.batch_count
    def copy = prior ? 'copy_artifact ' + shellQuote(prior.toString() + '/.') + ' state/ 1' : ':'
    def setup = ':'
    if (worker.phase == 'merge_batch_meta') {
        args.batch_metadata_output_dir = 'batch_exports/meta'
        def roots = batch_roots instanceof Collection ? batch_roots : [batch_roots]
        def gather = '''import os, sys
from pathlib import Path
output = Path("batch_exports")
created = set()
for argument in sys.argv[1:]:
    root = Path(argument)
    for kind in ("data", "meta"):
        source = root / kind
        if not source.is_dir():
            raise FileNotFoundError(source)
        for directory, _, files in os.walk(source):
            target = output / kind / Path(directory).relative_to(source)
            if target not in created:
                target.mkdir(parents=True, exist_ok=True)
                created.add(target)
            for name in files:
                os.link(Path(directory) / name, target / name)
'''
        setup = shellQuote(worker.settings.executables.python) + ' -c ' + shellQuote(gather) + ' ' +
            roots.collect { shellQuote(it.toString()) }.join(' ')
    }
    def roots = batch_roots instanceof Collection ? batch_roots : [batch_roots]
    if (roots) args.batch_output_dir = roots[0].toString() + '/data'
    if (worker.phase.endsWith('_plan')) {
        def domain = worker.settings.parameters.domain
        args[domain + '_chunk_size'] = worker.settings.parameters.person_chunk_size
        args.batch_output_dir = roots[0].toString() + '/data'
        args.finalize_output_dir = 'plan_fragments'
        setup = 'mkdir -p ' + [domain, domain + '_bridge'].collect { shellQuote('plan_fragments/' + it) }.join(' ')
    }
    if (worker.phase.endsWith('_assemble')) {
        args.finalize_output_dir = 'assembled'
        def sets = fragments instanceof Collection ? fragments : [fragments]
        setup = 'mkdir assembled\n' + sets.collect { root ->
            'cp -al -- ' + shellQuote(root.toString() + '/.') + ' assembled/'
        }.join('\n')
    }
    def metadata = ':'
    if (worker.phase.endsWith('_plan')) {
        def domain = worker.settings.parameters.domain
        def sourced = domain in ['measurement', 'drug', 'observation']
        def sourceColumn = sourced ? 'source_table' : "''::VARCHAR AS source_table"
        def query = "SELECT ${sourceColumn}, chunk_id, min_person_id, max_person_id, row_count, ${domain}_id_start AS id_start, ${domain}_id_end AS id_end FROM meta.resume_${domain}_chunk_plan ORDER BY ${sourced ? 'source_priority, ' : ''}chunk_id;"
        metadata = '"$DUCKDB_BIN" -unsigned -readonly -batch -json state/work.duckdb -c ' + shellQuote(query) + ' > plan.json\n[[ -s plan.json ]] || printf \'[]\\n\' > plan.json'
    }
    """
    ${worker.execution.environment}
    ${registerWork(worker, ['state', 'partitions.duckdb', 'batch_exports', 'plan_fragments', 'assembled'])}
    mkdir state
    ${copy}
    ${setup}
    ${rendererCommand(worker, 'build-cdm', args)}
    printf '\\nCHECKPOINT;\\n' >> rendered.sql
    ${shellQuote(worker.settings.executables.bash)} ${shellQuote(helper)} state/work.duckdb rendered.sql
    ${metadata}
    """
}

workflow CDM_PHASE {
    take:
    context
    phase
    previous
    main:
    def code = cdmCode(context)
    def locations = [tnx_dir: context.paths.formatted_dir, source_db: context.paths.formatted_dir + '/deduplication.duckdb', vocab_dir: context.paths.vocab_dir]
    selected = previous.filter { cdmPhaseNeeded(phase, it) }
    skipped = previous.filter { !cdmPhaseNeeded(phase, it) }
    jobs = selected.map { bundle ->
        tuple(workerSpec(context, 'BUILD_CDM', phase), locations, bundle.assembly ? [bundle.assembly] : [],
            bundle.sources ?: [], bundle.batch_roots ?: (bundle.batches ? [bundle.batches] : []), bundle.fragments ?: [])
    }
    CDM_STAGE_JOB(jobs, code.template, code.helper, code.base, code.modules, code.resolver, code.policy)
    completed = selected.combine(CDM_STAGE_JOB.out.assembly).map { bundle, assembly ->
        def result = bundle + [assembly: assembly]
        if (phase == 'partition') result.partition = assembly.parent.resolve('partitions.duckdb')
        if (phase == 'merge_batch_meta') {
            result.batches = assembly.parent.resolve('batch_exports')
            result.batch_roots = []
            result.sources = []
            result.remove('partition')
        }
        if (phase.endsWith('_plan')) {
            result.plan = assembly.parent.resolve('plan.json')
            result.seeds = assembly.parent.resolve('plan_fragments')
        }
        if (phase.endsWith('_assemble')) {
            result.fragments = []
            result.remove('plan')
            result.remove('seeds')
        }
        if (phase == 'finalize_tail') result.remove('batches')
        result
    }
    checkpoints = completed.map { bundle -> tuple(phase, bundle) }
    CDM_CHECKPOINT(context, checkpoints)
    emit:
    ready = skipped.mix(CDM_CHECKPOINT.out.map { cdmBundle(readJson(it)) })
}

workflow CDM_PREP {
    take: context; previous
    main: CDM_PHASE(context, 'prep', previous)
    emit: ready = CDM_PHASE.out.ready
}
workflow CDM_PARTITION {
    take: context; previous
    main: CDM_PHASE(context, 'partition', previous)
    emit: ready = CDM_PHASE.out.ready
}

process CDM_BATCH {
    label 'etl_worker'
    tag batch_id
    input:
    val worker
    tuple val(batch_id), path(prepared_db, stageAs: 'prepared/*'), path(partitions, stageAs: 'partition/*')
    path template
    path helper
    path renderer_base, stageAs: 'code/etl_sql_renderer/*'
    path renderer_modules, stageAs: 'code/etl_sql_renderer/renderers/*'
    path resolver_base, stageAs: 'code/etl_config_resolver/*'
    path resolver_policy, stageAs: 'code/etl_config_resolver/deduplication/*'
    output:
    tuple val(batch_id), path('exports')
    script:
    def folders = cdmBatchFolders().collect { 'data/' + it } + cdmMetaFolders().collect { 'meta/' + it }
    def directories = folders.collect { shellQuote('exports/' + it) }.join(' ')
    def basename = 'batch_' + String.format('%06d', batch_id) + '.parquet'
    def validate = 'import sys; from pathlib import Path; root=Path(sys.argv[1]); expected=set(sys.argv[2:]); actual={str(p.relative_to(root)) for p in root.rglob("*") if p.is_file()}; assert actual==expected, "Incomplete or unexpected batch export set"; assert all((root/p).stat().st_size>0 for p in expected)'
    """
    ${worker.execution.environment}
    ${registerWork(worker, ['exports', 'batch_work.duckdb'])}
    copy_artifact ${shellQuote(prepared_db)} batch_work.duckdb
    mkdir -p ${directories}
    ${rendererCommand(worker, 'build-cdm', [template: template, output: 'rendered.sql', phase: 'batch',
        cdm_policies_json: groovy.json.JsonOutput.toJson(worker.settings.policies), partition_db: partitions,
        batch_output_dir: 'exports/data', batch_metadata_output_dir: 'exports/meta',
        batch_count: worker.settings.parameters.batch_count, batch_id: batch_id, batch_remainder: batch_id])}
    ${shellQuote(worker.settings.executables.bash)} ${shellQuote(helper)} batch_work.duckdb rendered.sql
    ${shellQuote(worker.settings.executables.python)} -c ${shellQuote(validate)} exports ${folders.collect { shellQuote(it + '/' + basename) }.join(' ')}
    rm -- batch_work.duckdb
    """
}

workflow CDM_BATCHES {
    take: context; previous
    main:
    def code = cdmCode(context)
    def worker = workerSpec(context, 'BUILD_CDM', 'batch')
    def count = worker.settings.parameters.batch_count
    selected = previous.filter { cdmPhaseNeeded('merge_batch_meta', it) }
    skipped = previous.filter { !cdmPhaseNeeded('merge_batch_meta', it) }
    jobs = selected.flatMap { bundle ->
        (0..<count).collect { id -> tuple(id, bundle.assembly.resolve('work.duckdb'), bundle.partition) }
    }
    CDM_BATCH(worker, jobs, code.template, code.helper, code.base, code.modules, code.resolver, code.policy)
    gathered = CDM_BATCH.out.toList().map { rows -> [rows: rows] }
    completed = selected.combine(gathered).map { bundle, group -> cdmBatchBundle(bundle, count, group.rows) }
    emit: ready = skipped.mix(completed)
}

workflow CDM_MERGE_BATCH_META {
    take: context; previous
    main: CDM_PHASE(context, 'merge_batch_meta', previous)
    emit: ready = CDM_PHASE.out.ready
}

process CDM_DOMAIN_CHUNK {
    label 'etl_worker'
    tag "${worker.settings.parameters.domain}:${chunk.source_table}:${chunk.chunk_id}"
    input:
    val worker
    tuple val(chunk), path(planned_db, stageAs: 'planned/*'), path(batches, stageAs: 'batches')
    path template
    path helper
    path renderer_base, stageAs: 'code/etl_sql_renderer/*'
    path renderer_modules, stageAs: 'code/etl_sql_renderer/renderers/*'
    path resolver_base, stageAs: 'code/etl_config_resolver/*'
    path resolver_policy, stageAs: 'code/etl_config_resolver/deduplication/*'
    output:
    tuple val(cdmChunkKey(chunk)), path('exports')
    script:
    def domain = worker.settings.parameters.domain
    def args = [template: template, output: 'rendered.sql', phase: domain + '_chunk',
        cdm_policies_json: groovy.json.JsonOutput.toJson(worker.settings.policies),
        batch_output_dir: 'batches/data', finalize_output_dir: 'exports', chunk_id: chunk.chunk_id]
    args[domain + '_chunk_size'] = worker.settings.parameters.person_chunk_size
    if (chunk.source_table) args.source_table = chunk.source_table
    def basename = (chunk.source_table ? chunk.source_table + '_' : '') + 'chunk_' + String.format('%06d', chunk.chunk_id) + '.parquet'
    def files = [domain + '/' + basename, domain + '_bridge/' + basename]
    def validate = 'import sys; from pathlib import Path; root=Path("exports"); expected=set(sys.argv[1:]); actual={str(p.relative_to(root)) for p in root.rglob("*") if p.is_file()}; assert actual==expected, "Incomplete or unexpected chunk output set"; assert all((root/p).stat().st_size>0 for p in expected)'
    """
    ${worker.execution.environment}
    ${registerWork(worker, ['exports'])}
    mkdir -p ${shellQuote('exports/' + domain)} ${shellQuote('exports/' + domain + '_bridge')}
    ${rendererCommand(worker, 'build-cdm', args)}
    ${shellQuote(worker.settings.executables.bash)} ${shellQuote(helper)} --readonly ${shellQuote(planned_db)} rendered.sql
    ${shellQuote(worker.settings.executables.python)} -c ${shellQuote(validate)} ${files.collect { shellQuote(it) }.join(' ')}
    """
}

workflow CDM_DOMAIN_WORKERS {
    take: context; domain; previous
    main:
    def code = cdmCode(context)
    CDM_PHASE(context, domain + '_plan', previous)
    planned = CDM_PHASE.out.ready
    jobs = planned.flatMap { bundle ->
        cdmPhaseNeeded(domain + '_assemble', bundle) ?
            cdmPlan(bundle.plan).collect { chunk -> tuple(chunk, bundle.assembly.resolve('work.duckdb'), bundle.batches) } : []
    }
    CDM_DOMAIN_CHUNK(workerSpec(context, 'BUILD_CDM', domain + '_chunk'), jobs,
        code.template, code.helper, code.base, code.modules, code.resolver, code.policy)
    gathered = CDM_DOMAIN_CHUNK.out.toList().map { rows -> [rows: rows] }
    completed = planned.combine(gathered).map { bundle, group ->
        cdmPhaseNeeded(domain + '_assemble', bundle) ? cdmChunkBundle(bundle, group.rows) : bundle
    }
    emit: ready = completed
}

workflow CDM_DOMAIN_FINALIZE {
    take: context; domain; previous
    main:
    CDM_DOMAIN_WORKERS(context, domain, previous)
    CDM_PHASE(context, domain + '_assemble', CDM_DOMAIN_WORKERS.out.ready)
    emit: ready = CDM_PHASE.out.ready
}

workflow CDM_CONDITION {
    take: context; previous
    main: CDM_DOMAIN_FINALIZE(context, 'condition', previous)
    emit: ready = CDM_DOMAIN_FINALIZE.out.ready
}
workflow CDM_PROCEDURE {
    take: context; previous
    main: CDM_DOMAIN_FINALIZE(context, 'procedure', previous)
    emit: ready = CDM_DOMAIN_FINALIZE.out.ready
}
workflow CDM_MEASUREMENT {
    take: context; previous
    main: CDM_DOMAIN_FINALIZE(context, 'measurement', previous)
    emit: ready = CDM_DOMAIN_FINALIZE.out.ready
}
workflow CDM_DRUG {
    take: context; previous
    main: CDM_DOMAIN_FINALIZE(context, 'drug', previous)
    emit: ready = CDM_DOMAIN_FINALIZE.out.ready
}
workflow CDM_OBSERVATION {
    take: context; previous
    main: CDM_DOMAIN_FINALIZE(context, 'observation', previous)
    emit: ready = CDM_DOMAIN_FINALIZE.out.ready
}

workflow CDM_DEVICE {
    take: context; previous
    main: CDM_PHASE(context, 'device', previous)
    emit: ready = CDM_PHASE.out.ready
}
workflow CDM_FINALIZE_TAIL {
    take: context; previous
    main: CDM_PHASE(context, 'finalize_tail', previous)
    emit: ready = CDM_PHASE.out.ready
}

process CDM_FINISHED {
    label 'etl_control'
    tag 'completed CDM database'
    input:
    tuple val(worker), path(assembly)
    output:
    tuple val('cdm_build.duckdb'), path('cdm_build.duckdb')
    script:
    def python = worker.settings.executables.python
    def verify = 'import sys; from pathlib import Path; p=Path(sys.argv[1]); assert p.is_file() and p.stat().st_size>0; assert not Path(str(p)+".wal").exists(), "CDM database still has a WAL"'
    """
    ${workerEnvironment(worker)}
    ${registerWork(worker, ['cdm_build.duckdb'])}
    ${shellQuote(python)} -c ${shellQuote(verify)} ${shellQuote(assembly.toString() + '/work.duckdb')}
    if ! ln -- ${shellQuote(assembly.toString() + '/work.duckdb')} cdm_build.duckdb 2>/dev/null; then
        if ! cp --reflink=always -- ${shellQuote(assembly.toString() + '/work.duckdb')} cdm_build.duckdb 2>/dev/null; then
            ${shellQuote(python)} -c 'import shutil,sys; from pathlib import Path; required=Path(sys.argv[1]).stat().st_size; free=shutil.disk_usage(".").free; sys.exit("Insufficient space for completed CDM copy") if required>free else None' ${shellQuote(assembly.toString() + '/work.duckdb')}
            cp --reflink=never -- ${shellQuote(assembly.toString() + '/work.duckdb')} cdm_build.duckdb
        fi
    fi
    """
}

workflow RAW_DEDUP {
    take:
    context
    upstream
    main:
    STAGE_GATE(context, 'RAW_DEDUP', upstream)
    needs_work = STAGE_GATE.out.decision.filter { readJson(it).action == 'run' }
    jobs = needs_work.flatMap { gate ->
        def decision = readJson(gate)
        decision.contract.inputs.findAll { !(new File(it).name in decision.reused_artifacts.keySet()) }
            .collect { input -> tuple(new File(input).name, file(input)) }
    }
    RAW_DEDUP_FILE(workerSpec(context, 'RAW_DEDUP', 'file'), jobs,
                   file(context.paths.etl_dir + '/dedup_trinetx.sh'))
    reused = needs_work.flatMap { gate -> reusedTableRows(gate) }
    gathered = RAW_DEDUP_FILE.out.mix(reused).toList().map { rows -> [rows: rows] }
    completed = needs_work.combine(gathered).map { gate, group -> completionBundle('RAW_DEDUP', gate, group.rows) }
    STAGE_COMPLETE(context, completed)
    emit:
    published = STAGE_GATE.out.reused.mix(STAGE_COMPLETE.out)
}

workflow FORMAT_TRINETX {
    take:
    context
    upstream
    main:
    STAGE_GATE(context, 'FORMAT_TRINETX', upstream)
    needs_work = STAGE_GATE.out.decision.filter { readJson(it).action == 'run' }
    jobs = needs_work.flatMap { gate ->
        def decision = readJson(gate)
        def definition = decision.contract
        def inputs = definition.inputs.collectEntries { input -> [(new File(input).name): input] }
        definition.outputs.findAll { !(it.name in decision.reused_artifacts.keySet()) }.collect { output ->
            def input = inputs[output.name + '.csv']
            tuple(output.name, input ? [file(input)] : [])
        }
    }
    FORMAT_TABLE(workerSpec(context, 'FORMAT_TRINETX', 'table'), jobs,
        file(context.paths.sql_dir + '/format_trinetx.sql'), file(context.paths.etl_dir + '/run_duckdb.sh'),
        files(context.paths.project_dir + '/etl_sql_renderer/*.py'),
        files(context.paths.project_dir + '/etl_sql_renderer/renderers/*.py'),
        ['__init__.py', 'cohort.py', 'validation.py'].collect { file(context.paths.project_dir + '/etl_config_resolver/' + it) },
        files(context.paths.project_dir + '/etl_config_resolver/deduplication/*.py'))
    reused = needs_work.flatMap { gate -> reusedTableRows(gate) }
    gathered = FORMAT_TABLE.out.mix(reused).toList().map { rows -> [rows: rows] }
    completed = needs_work.combine(gathered).map { gate, group -> completionBundle('FORMAT_TRINETX', gate, group.rows) }
    STAGE_COMPLETE(context, completed)
    emit:
    published = STAGE_GATE.out.reused.mix(STAGE_COMPLETE.out)
}

workflow DUPLICATE_CHECK {
    take:
    context
    upstream
    main:
    STAGE_GATE(context, 'DUPLICATE_CHECK', upstream)
    needs_work = STAGE_GATE.out.decision.filter { readJson(it).action == 'run' }
    inputs = needs_work.map { gate ->
        def definition = readJson(gate).contract
        def directories = definition.inputs.collect { new File(it).parent }.unique()
        if (directories.size() != 1)
            throw new IllegalArgumentException('Duplicate-check inputs must share their published formatted directory')
        // Persisted views must reference published inputs, never disposable task
        // paths. Explicit path inputs still track these same files for caching.
        tuple(directories[0], definition.inputs.collect { file(it) })
    }
    template = file(context.paths.sql_dir + '/trinetx_duplicate_check.sql')
    helper = file(context.paths.etl_dir + '/run_duckdb.sh')
    renderer_base = files(context.paths.project_dir + '/etl_sql_renderer/*.py')
    renderer_modules = files(context.paths.project_dir + '/etl_sql_renderer/renderers/*.py')
    resolver_base = ['__init__.py', 'cohort.py', 'validation.py'].collect { file(context.paths.project_dir + '/etl_config_resolver/' + it) }
    resolver_policy = files(context.paths.project_dir + '/etl_config_resolver/deduplication/*.py')
    DUPCHECK_DETECT(workerSpec(context, 'DUPLICATE_CHECK', 'detect'), inputs,
        template, helper, renderer_base, renderer_modules, resolver_base, resolver_policy)
    DUPCHECK_REPORT(workerSpec(context, 'DUPLICATE_CHECK', 'report'), inputs, DUPCHECK_DETECT.out,
        template, helper, renderer_base, renderer_modules, resolver_base, resolver_policy)
    gathered = DUPCHECK_REPORT.out.database.mix(DUPCHECK_REPORT.out.summary).toList().map { rows -> [rows: rows] }
    completed = needs_work.combine(gathered).map { gate, group -> completionBundle('DUPLICATE_CHECK', gate, group.rows) }
    STAGE_COMPLETE(context, completed)
    emit:
    published = STAGE_GATE.out.reused.mix(STAGE_COMPLETE.out)
}

workflow DEDUPLICATION {
    take:
    context
    upstream
    main:
    STAGE_GATE(context, 'DEDUPLICATION', upstream)
    needs_work = STAGE_GATE.out.decision.filter { readJson(it).action == 'run' }
    def code = dedupCode(context)
    duplicate_input = needs_work.map { gate -> file(readJson(gate).contract.inputs.find { it.endsWith('.duckdb') }) }
    DEDUP_RESOLVE(workerSpec(context, 'DEDUPLICATION', 'consolidate'), duplicate_input, code.resolver, code.policy)
    planned = DEDUP_RESOLVE.out.map { path -> [execution: readJson(path), counts: []] }
    def waves = context.machine.stages.deduplication.duplicate_counts.waves
    DEDUP_COUNT_WAVE_1(context, waves.size() > 0 ? waves[0] : [], planned)
    DEDUP_COUNT_WAVE_2(context, waves.size() > 1 ? waves[1] : [], DEDUP_COUNT_WAVE_1.out.counts)
    DEDUP_COUNT_WAVE_3(context, waves.size() > 2 ? waves[2] : [], DEDUP_COUNT_WAVE_2.out.counts)
    DEDUP_COUNT_WAVE_4(context, waves.size() > 3 ? waves[3] : [], DEDUP_COUNT_WAVE_3.out.counts)
    DEDUP_COUNT_WAVE_5(context, waves.size() > 4 ? waves[4] : [], DEDUP_COUNT_WAVE_4.out.counts)
    ready = DEDUP_COUNT_WAVE_5.out.counts.map { bundle ->
        countWaveBundle([execution: bundle.execution, counts: []],
            ['lab', 'procedure', 'diagnosis', 'vitals', 'medication'], bundle.counts)
    }
    DEDUP_TYPE3_MAP(context, ready)
    DEDUP_CONSOLIDATE(context, DEDUP_TYPE3_MAP.out.prepared)
    DEDUP_PREP(context, DEDUP_CONSOLIDATE.out.prepared)
    DEDUP_TYPE2_MAP(context, DEDUP_PREP.out.prepared)
    DEDUP_SMALL_DOMAINS(context, DEDUP_TYPE2_MAP.out.prepared)
    DEDUP_LAB(context, DEDUP_SMALL_DOMAINS.out.ready)
    DEDUP_INGREDIENT(context, DEDUP_LAB.out.ready)
    domains = DEDUP_INGREDIENT.out.ready.map { bundle ->
        domainBundle([execution: bundle.execution, assembly: bundle.assembly], dedupDomains(), bundle.domains)
    }
    merge_input = domains.map { bundle ->
        tuple(bundle.execution, bundle.assembly, bundle.domains.collect { it[0] }, bundle.domains.collect { it[1] })
    }
    DEDUP_MERGE(workerSpec(context, 'DEDUPLICATION', 'merge'), merge_input,
        code.template, code.helper, code.base, code.modules, code.resolver, code.policy)
    finalize_input = domains.combine(DEDUP_MERGE.out).map { bundle, assembly -> tuple(bundle.execution, assembly) }
    DEDUP_FINALIZE(workerSpec(context, 'DEDUPLICATION', 'finalize'), finalize_input,
        code.template, code.helper, code.base, code.modules, code.resolver, code.policy)
    gathered = DEDUP_FINALIZE.out.toList().map { rows -> [rows: rows] }
    completed = needs_work.combine(gathered).map { gate, group -> completionBundle('DEDUPLICATION', gate, group.rows) }
    STAGE_COMPLETE(context, completed)
    emit:
    published = STAGE_GATE.out.reused.mix(STAGE_COMPLETE.out)
    counts = ready
    prepared = DEDUP_TYPE2_MAP.out.prepared
    domain_outputs = domains
}

workflow BUILD_CDM {
    take:
    context
    upstream
    main:
    STAGE_GATE(context, 'BUILD_CDM', upstream)
    needs_work = STAGE_GATE.out.decision.filter { readJson(it).action == 'run' }
    CDM_RESUME(context, needs_work)
    inputs = CDM_RESUME.out.map { cdmBundle(readJson(it)) }
    CDM_PREP(context, inputs)
    CDM_PARTITION(context, CDM_PREP.out.ready)
    CDM_BATCHES(context, CDM_PARTITION.out.ready)
    CDM_MERGE_BATCH_META(context, CDM_BATCHES.out.ready)
    CDM_CONDITION(context, CDM_MERGE_BATCH_META.out.ready)
    CDM_PROCEDURE(context, CDM_CONDITION.out.ready)
    CDM_MEASUREMENT(context, CDM_PROCEDURE.out.ready)
    CDM_DRUG(context, CDM_MEASUREMENT.out.ready)
    CDM_DEVICE(context, CDM_DRUG.out.ready)
    CDM_OBSERVATION(context, CDM_DEVICE.out.ready)
    CDM_FINALIZE_TAIL(context, CDM_OBSERVATION.out.ready)
    final_input = CDM_FINALIZE_TAIL.out.ready.map { bundle -> tuple(workerSpec(context, 'BUILD_CDM', 'finalize_tail'), bundle.assembly) }
    CDM_FINISHED(final_input)
    gathered = CDM_FINISHED.out.toList().map { rows -> [rows: rows] }
    completed = needs_work.combine(gathered).map { gate, group -> completionBundle('BUILD_CDM', gate, group.rows) }
    STAGE_COMPLETE(context, completed)
    emit:
    published = STAGE_GATE.out.reused.mix(STAGE_COMPLETE.out)
}

process PACKAGE_RESUME {
    label 'etl_control'
    tag stage
    input:
    val context
    val stage
    path gate_file
    output:
    path 'bundle.json'
    script:
    """
    ${controlCommand(context, 'checkpoint-resume', [stage: stage, gate: gate_file, output: 'bundle.json'])}
    """
}

process PACKAGE_CHECKPOINT {
    label 'etl_control'
    tag "${stage}:${phase}"
    input:
    val context
    val stage
    tuple val(phase), val(bundle)
    output:
    path 'checkpoint.json'
    script:
    """
    printf '%s\\n' ${shellQuote(groovy.json.JsonOutput.toJson(bundle))} > bundle.json
    ${controlCommand(context, 'checkpoint', [stage: stage, phase: phase, bundle: 'bundle.json', output: 'checkpoint.json'])}
    """
}

def packageRows(document) {
    document.bundle.sources.collect { name, path -> tuple(name, file(path)) }
}

process FINAL_PACKAGE {
    label 'etl_worker'
    label 'etl_mutation'
    tag 'package'
    input:
    val worker
    tuple val(run_id), val(source_db), val(raw_dir), val(vocab_dir), val(output_db), path(sources, stageAs: 'sources/source??/*')
    path template
    path helper
    path renderer_base, stageAs: 'code/etl_sql_renderer/*'
    path renderer_modules, stageAs: 'code/etl_sql_renderer/renderers/*'
    path resolver_base, stageAs: 'code/etl_config_resolver/*'
    path resolver_policy, stageAs: 'code/etl_config_resolver/deduplication/*'
    output:
    tuple val('Trinetx_OMOP_final.duckdb'), path('Trinetx_OMOP_final.duckdb')
    script:
    """
    ${duckdbEnvironment(worker)}
    ${registerWork(worker, ['Trinetx_OMOP_final.duckdb'])}
    ${rendererCommand(worker, 'final-omop-build', [template: template, output: 'rendered.sql',
        source_db: source_db, raw_dir: raw_dir, vocab_dir: vocab_dir, output_db: output_db,
        run_id: run_id, cdm_policies_json: groovy.json.JsonOutput.toJson(worker.settings.policies),
        cohort_config_json: groovy.json.JsonOutput.toJson(worker.settings.cohort)])}
    ${shellQuote(worker.settings.executables.bash)} ${shellQuote(helper)} Trinetx_OMOP_final.duckdb rendered.sql
    test -s Trinetx_OMOP_final.duckdb
    test ! -e Trinetx_OMOP_final.duckdb.wal
    """
}

workflow FINAL_OMOP_BUILD {
    take:
    context
    upstream
    main:
    STAGE_GATE(context, 'FINAL_OMOP_BUILD', upstream)
    needs_work = STAGE_GATE.out.decision.filter { readJson(it).action == 'run' }
    PACKAGE_RESUME(context, 'FINAL_OMOP_BUILD', needs_work)
    recovered = PACKAGE_RESUME.out.map { readJson(it) }
    selected = recovered.filter { !it.phase }
    inputs = selected.combine(needs_work).map { document, gate ->
        def decision = readJson(gate)
        tuple(context.run_id, decision.contract.inputs[0], context.paths.raw_dir,
            context.paths.vocab_dir, decision.contract.outputs[0].path,
            decision.contract.inputs.collect { file(it) })
    }
    def code = sqlWorkerCode(context, 'final_omop_build.sql')
    FINAL_PACKAGE(workerSpec(context, 'FINAL_OMOP_BUILD', 'package'), inputs,
        code.template, code.helper, code.base, code.modules, code.resolver, code.policy)
    checkpoints = FINAL_PACKAGE.out.map { name, database ->
        tuple('package', [sources: [(name): database.toString()]])
    }
    PACKAGE_CHECKPOINT(context, 'FINAL_OMOP_BUILD', checkpoints)
    ready = recovered.filter { it.phase == 'package' }.mix(PACKAGE_CHECKPOINT.out.map { readJson(it) })
    gathered = ready.map { [rows: packageRows(it)] }
    completed = needs_work.combine(gathered).map { gate, group -> completionBundle('FINAL_OMOP_BUILD', gate, group.rows) }
    STAGE_COMPLETE(context, completed)
    emit:
    published = STAGE_GATE.out.reused.mix(STAGE_COMPLETE.out)
}

process DQD_RUN {
    label 'etl_worker'
    label 'etl_mutation'
    tag 'dqd'
    input:
    val worker
    tuple val(report_id), path(source_db, stageAs: 'source/*')
    path wrapper
    path r_script
    output:
    tuple val(report_id), path('reports/*.json'), path('reports/*.csv')
    script:
    """
    ${workerEnvironment(worker)}
    ${registerWork(worker, ['reports', 'duckdb_extensions'])}
    mkdir reports
    test ! -e ${shellQuote(source_db.toString() + '.wal')}
    export DB_FILE=${shellQuote(source_db)}
    export OMOP_DIR="\$(dirname -- "\$DB_FILE")"
    export DQD_PHASE=checks
    export DQD_OUTPUT_DIR="\$PWD/reports"
    export R_SCRIPT=${shellQuote(r_script)}
    export RSCRIPT_BIN=${shellQuote(worker.settings.executables.rscript)}
    export RUN_ID=${shellQuote(report_id)}
    export DQD_JSON_FILE="\$DQD_OUTPUT_DIR/dqd_results_\$RUN_ID.json"
    export DQD_CSV_FILE="\$DQD_OUTPUT_DIR/dqd_results_\$RUN_ID.csv"
    export DUCKDB_EXTENSION_DIR="\$PWD/duckdb_extensions"
    export DQD_THREADS=1
    export DUCKDB_THREADS=${shellQuote(worker.settings.threads)}
    export DUCKDB_MEMORY_LIMIT=${shellQuote(worker.settings.engine_memory.toString() + 'B')}
    export DUCKDB_MAX_TEMP_SIZE=${shellQuote(worker.settings.spill_limit.toString() + 'B')}
    export KEEP_TEMP=${shellQuote(worker.settings.parameters.keep_temp ? '1' : '0')}
    ${shellQuote(worker.settings.executables.bash)} ${shellQuote(wrapper)}
    test ! -e ${shellQuote(source_db.toString() + '.wal')}
    test -s "\$DQD_JSON_FILE"
    test -s "\$DQD_CSV_FILE"
    """
}

workflow DQD_CHECKS {
    take:
    context
    previous
    main:
    selected = previous.filter { !it.phase }
    inputs = selected.map { document -> tuple(document.bundle.report_id,
        file(context.paths.omop_dir + '/Trinetx_OMOP_final.duckdb')) }
    DQD_RUN(workerSpec(context, 'OMOP_DQD', 'run'), inputs,
        file(context.paths.etl_dir + '/run_omop_data_quality_check.sh'),
        file(context.paths.r_dir + '/omop_data_quality_check.R'))
    checkpoints = DQD_RUN.out.map { report_id, json, csv ->
        tuple('checks', [report_id: report_id, sources: [dqd_json: json.toString(), dqd_csv: csv.toString()]])
    }
    PACKAGE_CHECKPOINT(context, 'OMOP_DQD', checkpoints)
    emit:
    ready = previous.filter { it.phase }.mix(PACKAGE_CHECKPOINT.out.map { readJson(it) })
}

process DQD_IMPORT {
    label 'etl_worker'
    label 'etl_mutation'
    tag 'import results'
    input:
    val worker
    tuple val(report_id), path(source_db, stageAs: 'source/*'), path(json_report, stageAs: 'reports/*'), path(csv_report, stageAs: 'reports/*')
    path wrapper
    path r_script
    output:
    tuple val('Trinetx_OMOP_final.duckdb'), path('database/Trinetx_OMOP_final.duckdb')
    script:
    """
    ${workerEnvironment(worker)}
    ${registerWork(worker, ['database', 'duckdb_extensions'])}
    mkdir database
    test ! -e ${shellQuote(source_db.toString() + '.wal')}
    copy_artifact ${shellQuote(source_db)} database/Trinetx_OMOP_final.duckdb
    export OMOP_DIR="\$PWD/database"
    export DB_FILE="\$OMOP_DIR/Trinetx_OMOP_final.duckdb"
    export DQD_PHASE=import
    export DQD_OUTPUT_DIR="\$PWD/reports"
    export R_SCRIPT=${shellQuote(r_script)}
    export RSCRIPT_BIN=${shellQuote(worker.settings.executables.rscript)}
    export RUN_ID=${shellQuote(report_id)}
    export DQD_JSON_FILE=${shellQuote(json_report)}
    export DQD_CSV_FILE=${shellQuote(csv_report)}
    export DUCKDB_EXTENSION_DIR="\$PWD/duckdb_extensions"
    export DQD_THREADS=1
    export DUCKDB_THREADS=${shellQuote(worker.settings.threads)}
    export DUCKDB_MEMORY_LIMIT=${shellQuote(worker.settings.engine_memory.toString() + 'B')}
    export DUCKDB_MAX_TEMP_SIZE=${shellQuote(worker.settings.spill_limit.toString() + 'B')}
    export KEEP_TEMP=${shellQuote(worker.settings.parameters.keep_temp ? '1' : '0')}
    ${shellQuote(worker.settings.executables.bash)} ${shellQuote(wrapper)}
    printf 'CHECKPOINT;\\n' > checkpoint.sql
    ${shellQuote(worker.settings.executables.duckdb)} "\$DB_FILE" -bail -f checkpoint.sql
    test -s "\$DB_FILE"
    test ! -e "\$DB_FILE.wal"
    test -s "\$DQD_JSON_FILE"
    test -s "\$DQD_CSV_FILE"
    """
}

workflow DQD_IMPORT_RESULTS {
    take:
    context
    previous
    main:
    selected = previous.filter { it.phase == 'checks' }
    inputs = selected.map { document -> tuple(document.bundle.report_id,
        file(context.paths.omop_dir + '/Trinetx_OMOP_final.duckdb'),
        file(document.bundle.sources.dqd_json), file(document.bundle.sources.dqd_csv)) }
    DQD_IMPORT(workerSpec(context, 'OMOP_DQD', 'run'), inputs,
        file(context.paths.etl_dir + '/run_omop_data_quality_check.sh'),
        file(context.paths.r_dir + '/omop_data_quality_check.R'))
    checkpoints = selected.combine(DQD_IMPORT.out).map { document, name, database ->
        tuple('import', document.bundle + [sources: document.bundle.sources + [(name): database.toString()]])
    }
    PACKAGE_CHECKPOINT(context, 'OMOP_DQD', checkpoints)
    emit:
    ready = previous.filter { it.phase == 'import' }.mix(PACKAGE_CHECKPOINT.out.map { readJson(it) })
}

workflow OMOP_DQD {
    take:
    context
    upstream
    main:
    STAGE_GATE(context, 'OMOP_DQD', upstream)
    needs_work = STAGE_GATE.out.decision.filter { readJson(it).action == 'run' }
    PACKAGE_RESUME(context, 'OMOP_DQD', needs_work)
    DQD_CHECKS(context, PACKAGE_RESUME.out.map { readJson(it) })
    DQD_IMPORT_RESULTS(context, DQD_CHECKS.out.ready)
    gathered = DQD_IMPORT_RESULTS.out.ready.map { [rows: packageRows(it)] }
    completed = needs_work.combine(gathered).map { gate, group -> completionBundle('OMOP_DQD', gate, group.rows) }
    STAGE_COMPLETE(context, completed)
    emit:
    published = STAGE_GATE.out.reused.mix(STAGE_COMPLETE.out)
}

workflow {
    def options = validateRunOptions()
    def context = loadSnapshot()
    log.info "Configuration snapshot: ${context.snapshot}"
    // Record the outcome after Nextflow has terminated pending/running tasks.
    // The recorder touches only active stages owned by this invocation.
    workflow.onComplete = {
        if (!workflow.success && options.mode == 'execute')
            recordInvocationFailure(context, workflow.exitStatus, workflow.errorReport ?: workflow.errorMessage)
    }
    if (options.mode == 'plan') {
        PLAN_STATE(context)
        PLAN_STATE.out.view { readJson(it).collect { row -> "${row.stage}: ${row.status} — ${row.reason}" }.join('\n') }
    } else if (options.mode == 'accept') {
        ACCEPT_STATE(context, options)
        ACCEPT_STATE.out.view { readJson(it).collect { row -> "${row.stage}: accepted (${row.reason})" }.join('\n') }
    } else {
        RAW_DEDUP(context, Channel.value(file(context.snapshot)))
        if (stageEnabled('FORMAT_TRINETX', options))
            FORMAT_TRINETX(context, RAW_DEDUP.out.published)
        if (stageEnabled('DUPLICATE_CHECK', options))
            DUPLICATE_CHECK(context, FORMAT_TRINETX.out.published)
        if (stageEnabled('DEDUPLICATION', options))
            DEDUPLICATION(context, DUPLICATE_CHECK.out.published)
        if (stageEnabled('BUILD_CDM', options))
            BUILD_CDM(context, DEDUPLICATION.out.published)
        if (stageEnabled('FINAL_OMOP_BUILD', options))
            FINAL_OMOP_BUILD(context, BUILD_CDM.out.published)
        if (stageEnabled('OMOP_DQD', options))
            OMOP_DQD(context, FINAL_OMOP_BUILD.out.published)
        def finalStage = options.until ?: 'OMOP_DQD'
        if (finalStage == 'RAW_DEDUP') RAW_DEDUP.out.published.view { "${readJson(it).stage}: published outputs ready" }
        if (finalStage == 'FORMAT_TRINETX') FORMAT_TRINETX.out.published.view { "${readJson(it).stage}: published outputs ready" }
        if (finalStage == 'DUPLICATE_CHECK') DUPLICATE_CHECK.out.published.view { "${readJson(it).stage}: published outputs ready" }
        if (finalStage == 'DEDUPLICATION') DEDUPLICATION.out.published.view { "${readJson(it).stage}: published outputs ready" }
        if (finalStage == 'BUILD_CDM') BUILD_CDM.out.published.view { "${readJson(it).stage}: published outputs ready" }
        if (finalStage == 'FINAL_OMOP_BUILD') FINAL_OMOP_BUILD.out.published.view { "${readJson(it).stage}: published outputs ready" }
        if (finalStage == 'OMOP_DQD') OMOP_DQD.out.published.view { "${readJson(it).stage}: published outputs ready" }
    }
}
