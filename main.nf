#!/usr/bin/env nextflow

nextflow.enable.dsl = 2

// Read required and optional configurations from the same preflight snapshot.
// JsonSlurperClassic returns ordinary maps suitable for Nextflow value inputs.
def snapshotConfiguration() {
    def forbidden = params.keySet().findAll { name -> !(name in ['mode', 'steps', 'until', 'reason']) }
    if (forbidden) throw new IllegalArgumentException("Unsupported parameter(s): ${forbidden.join(', ')}. Edit repository configuration files and use MAIN_launch_etl.sh.")
    def location = System.getenv('ETL_CONFIG_SNAPSHOT')
    if (!location) throw new IllegalArgumentException('Missing preflight snapshot. Launch through bin/MAIN_launch_etl.sh.')
    def snapshot = new groovy.json.JsonSlurperClassic().parseText(new File(location).text)
    if (snapshot.snapshot_version != 1 || snapshot.config_version != 1 ||
        !(snapshot.resolved instanceof Map) || snapshot.machine?.resolved?.config_version != 1 ||
        snapshot.cdm_policies?.supplied?.config_version != 1 ||
        !(snapshot.cdm_policies?.resolved instanceof Map) ||
        snapshot.deduplication?.supplied?.config_version != 1 ||
        !(snapshot.deduplication?.resolved instanceof Map) ||
        !(snapshot.deduplication?.plan instanceof Map) ||
        !(snapshot.cohort?.provided instanceof Boolean) ||
        snapshot.cohort?.resolved?.config_version != 1 ||
        !(snapshot.cohort?.resolved?.blocks instanceof List) ||
        !(snapshot.cohort?.stage_fingerprints instanceof Map) ||
        !snapshot.cohort.stage_fingerprints.FINAL_OMOP_BUILD ||
        !snapshot.cohort.stage_fingerprints.OMOP_DQD) {
        throw new IllegalArgumentException('Invalid preflight configuration snapshot')
    }
    log.info "Configuration snapshot: ${location}"
    [paths: snapshot.resolved, machine: snapshot.machine.resolved,
     policies: snapshot.cdm_policies.resolved,
     cohort: snapshot.cohort.resolved,
     deduplicationPlan: snapshot.deduplication.plan]
}

def validModes() {
    ['plan', 'execute', 'accept']
}

def stepNames() {
    [
        'RAW_DEDUP',
        'FORMAT_TRINETX',
        'DUPLICATE_CHECK',
        'DEDUPLICATION',
        'BUILD_CDM',
        'FINAL_OMOP_BUILD',
        'OMOP_DQD'
    ]
}

def stepRank() {
    stepNames().withIndex().collectEntries { step, idx -> [(step): idx] }
}

def splitListParam(value) {
    value.toString()
        .split(',')
        .collect { item -> item.trim() }
        .findAll { item -> item }
}

def shellQuote(value) {
    "'" + value.toString().replace("'", "'\"'\"'") + "'"
}

def policyEnvironment(policies, stage) {
    def values
    if (stage == 'format_trinetx') {
        values = [RULE_01_ENABLED: policies.reject_reversed_encounter_dates ? 1 : 0,
                  RULE_02_ENABLED: policies.reject_persons_without_birth_year ? 1 : 0,
                  RULE_05_ENABLED: policies.include_oncology_and_genomics ? 1 : 0]
    } else {
        values = [CDM_POLICIES_JSON: groovy.json.JsonOutput.toJson(policies)]
    }
    values.collect { name, value -> "${name}=${shellQuote(value)}" }.join(' ')
}

def cohortEnvironment(cohort) {
    "COHORT_CONFIG_JSON=${shellQuote(groovy.json.JsonOutput.toJson(cohort))}"
}

def stateArgs(paths, machine) {
    def options = paths.collectEntries { name, value ->
        def option = [logs_dir: 'wrapper-logs-dir', nextflow_logs_dir: 'logs-dir']
            .get(name, name.replace('_', '-'))
        [(option): value]
    }
    options['duckdb-bin'] = machine.executables.duckdb
    options['python-bin'] = machine.executables.python
    options['config-snapshot'] = System.getenv('ETL_CONFIG_SNAPSHOT')
    options.collect { name, value -> "--${name} ${shellQuote(value)}" }.join(' ')
}

def addAllocation(values, prefix, phase) {
    values[prefix + 'THREADS'] = phase.threads
    values[prefix + 'MEM_LIMIT'] = "${phase.memory}B"
    values[prefix + 'MAX_TEMP_SIZE'] = "${phase.spill_limit}B"
}

// Translate the resolved stage allocation to the wrappers' existing environment.
def machineEnvironment(stage, machine) {
    def settings = machine.stages[stage]
    def values = [PYTHON_BIN: machine.executables.python, TIME_BIN: machine.executables.time,
                  RSCRIPT_BIN: machine.executables.rscript, NUMACTL_BIN: machine.executables.numactl,
                  NUMACTL: machine.numa.mode == 'interleave' ? 1 : 0,
                  NUMA_NODES: machine.numa.nodes.join(',')]
    if (stage == 'raw_dedup') {
        values.PARALLEL = settings.sort_threads
        values.SORT_MEM = "${settings.sort_memory}b"
    } else if (stage == 'format_trinetx') {
        addAllocation(values, '', settings)
        values.MEMORY_LIMIT = values.remove('MEM_LIMIT')
        values.JOBS = settings.workers
    } else if (stage == 'duplicate_check') {
        addAllocation(values, '', settings)
        values.LOCK_RETRY_COUNT = settings.lock_retry_count
        values.LOCK_RETRY_SLEEP_SEC = settings.lock_retry_sleep_seconds
    } else if (stage == 'deduplication') {
        [COUNT_CONSOLIDATION_: 'count_consolidation', PREP_: 'prep', MAP_: 'map',
         DOMAIN_SMALL_: 'small_domains', DOMAIN_LARGE_: 'large_domains',
         MERGE_: 'merge', FINALIZE_: 'finalize'].each { prefix, phase ->
            addAllocation(values, prefix, settings[phase])
        }
        ['lab', 'procedure', 'diagnosis', 'vitals', 'medication'].each { domain ->
            addAllocation(values, domain.toUpperCase() + '_COUNT_', settings.duplicate_counts[domain])
        }
        values.COUNT_PARALLEL_JOBS = settings.duplicate_counts.workers
        values.DOMAIN_PARALLEL_JOBS = settings.small_domains.workers
    } else if (stage == 'build_cdm') {
        addAllocation(values, '', settings.serial_phases)
        addAllocation(values, 'BATCH_', settings.batches)
        values.BATCH_COUNT = settings.batch_count
        values.PARALLEL_BATCH_JOBS = settings.batches.workers
        values.LOG_DUCKDB_OUTPUT = settings.log_duckdb_output ? 1 : 0
        settings.finalize.each { domain, phase ->
            def name = domain.toUpperCase()
            addAllocation(values, 'FINALIZE_' + name + '_', phase)
            values['FINALIZE_' + name + '_PARALLEL_JOBS'] = phase.workers
            values[name + '_PERSON_CHUNK_SIZE'] = phase.person_chunk_size
        }
    } else if (stage == 'final_omop_build') {
        addAllocation(values, '', settings)
    } else if (stage == 'omop_dqd') {
        values.DQD_THREADS = settings.workers
        values.DUCKDB_THREADS = settings.threads
        values.DUCKDB_MEMORY_LIMIT = "${settings.memory}B"
        values.DUCKDB_MAX_TEMP_SIZE = "${settings.spill_limit}B"
        values.KEEP_TEMP = settings.keep_temp ? 1 : 0
    }
    values.collect { name, value -> "${name}=${shellQuote(value)}" }.join(' ')
}

def validateParams() {
    def mode = params.mode.toString()
    def requestedSteps = splitListParam(params.steps)
    def untilStep = params.until.toString().trim()
    def invalidSteps = requestedSteps.findAll { step -> !stepNames().contains(step) }

    if (!validModes().contains(mode)) {
        throw new IllegalArgumentException("Invalid --mode '${mode}'. Use one of: ${validModes().join(', ')}")
    }

    if (invalidSteps) {
        throw new IllegalArgumentException("Invalid --steps value(s): ${invalidSteps.join(', ')}. Use one or more of: ${stepNames().join(', ')}")
    }

    if (untilStep && !stepNames().contains(untilStep)) {
        throw new IllegalArgumentException("Invalid --until '${untilStep}'. Use one of: ${stepNames().join(', ')}")
    }

    if (untilStep && mode != 'execute') {
        throw new IllegalArgumentException("--until is only valid with --mode execute")
    }

    if (mode == 'accept') {
        if (!requestedSteps) {
            throw new IllegalArgumentException("--mode accept requires --steps")
        }

        if (!params.reason.toString().trim()) {
            throw new IllegalArgumentException("--mode accept requires --reason")
        }
    }
}

def shouldRunStep(step) {
    def untilStep = params.until.toString().trim()

    if (params.mode.toString() != 'execute') {
        return false
    }

    if (!untilStep) {
        return true
    }

    return stepRank()[step] <= stepRank()[untilStep]
}

process PLAN_STATE {
    tag 'plan'
    debug true
    cache false

    input:
    val paths
    val machine

    output:
    path 'plan.complete'

    script:
    """
    mkdir -p ${shellQuote(paths.state_dir)} ${shellQuote(paths.nextflow_logs_dir)}

    ${shellQuote(machine.executables.bash)} ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} plan ${stateArgs(paths, machine)}

    touch plan.complete
    """
}

process ACCEPT_STATE {
    tag 'accept'
    debug true
    cache false

    input:
    val paths
    val machine

    output:
    path 'accept.complete'

    script:
    """
    mkdir -p ${shellQuote(paths.state_dir)} ${shellQuote(paths.nextflow_logs_dir)}

    ${shellQuote(machine.executables.bash)} ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} accept \\
        ${stateArgs(paths, machine)} \\
        --steps ${shellQuote(params.steps)} \\
        --reason ${shellQuote(params.reason)}

    touch accept.complete
    """
}

process RAW_DEDUP {
    label 'etl'
    tag 'RAW_DEDUP'
    cache false

    input:
    val paths
    val machine

    output:
    path 'raw_dedup.complete'

    when:
    shouldRunStep('RAW_DEDUP')

    script:
    """
    mkdir -p ${shellQuote(paths.state_dir)} ${shellQuote(paths.nextflow_logs_dir)}

    set +e
    ${shellQuote(machine.executables.bash)} ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} should-run RAW_DEDUP ${stateArgs(paths, machine)}
    state_rc=\$?
    set -e

    if [[ "\$state_rc" -eq 0 ]]; then
        set +e
        env ${machineEnvironment('raw_dedup', machine)} \\
        RAW_DIR=${shellQuote(paths.raw_dir)} \\
        OUT_DIR=${shellQuote(paths.dedup_csv_dir)} \\
        LOG_DIR=${shellQuote(paths.logs_dir)} \\
        TEMP_BASE=${shellQuote(paths.temp_dir)} \\
        ${shellQuote(machine.executables.bash)} ${shellQuote(paths.etl_dir + '/dedup_trinetx.sh')}
        step_rc=\$?
        set -e

        if [[ "\$step_rc" -ne 0 ]]; then
            ${shellQuote(machine.executables.bash)} ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} mark-failed RAW_DEDUP ${stateArgs(paths, machine)} --exit-status "\$step_rc" --reason "wrapper failed with exit status \$step_rc"
            exit "\$step_rc"
        fi

        ${shellQuote(machine.executables.bash)} ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} mark-done RAW_DEDUP ${stateArgs(paths, machine)}
    elif [[ "\$state_rc" -eq 10 ]]; then
        echo "RAW_DEDUP fresh or accepted; wrapper not run."
    else
        echo "RAW_DEDUP blocked or helper error; wrapper not run." >&2
        exit "\$state_rc"
    fi

    touch raw_dedup.complete
    """
}

process FORMAT_TRINETX {
    label 'etl'
    tag 'FORMAT_TRINETX'
    cache false

    input:
    val paths
    val machine
    val policies
    path upstream_marker

    output:
    path 'format_trinetx.complete'

    when:
    shouldRunStep('FORMAT_TRINETX')

    script:
    """
    mkdir -p ${shellQuote(paths.state_dir)} ${shellQuote(paths.nextflow_logs_dir)}

    set +e
    ${shellQuote(machine.executables.bash)} ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} should-run FORMAT_TRINETX ${stateArgs(paths, machine)}
    state_rc=\$?
    set -e

    if [[ "\$state_rc" -eq 0 ]]; then
        set +e
        env ${machineEnvironment('format_trinetx', machine)} ${policyEnvironment(policies, 'format_trinetx')} \\
        IN_DIR=${shellQuote(paths.dedup_csv_dir)} \\
        OUT_DIR=${shellQuote(paths.formatted_dir)} \\
        LOG_DIR=${shellQuote(paths.logs_dir)} \\
        TEMP_BASE=${shellQuote(paths.temp_dir)} \\
        DUCKDB_BIN=${shellQuote(machine.executables.duckdb)} \\
        SQL_FILE=${shellQuote(paths.sql_dir + '/format_trinetx.sql')} \\
        ${shellQuote(machine.executables.bash)} ${shellQuote(paths.etl_dir + '/run_format_trinetx.sh')}
        step_rc=\$?
        set -e

        if [[ "\$step_rc" -ne 0 ]]; then
            ${shellQuote(machine.executables.bash)} ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} mark-failed FORMAT_TRINETX ${stateArgs(paths, machine)} --exit-status "\$step_rc" --reason "wrapper failed with exit status \$step_rc"
            exit "\$step_rc"
        fi

        ${shellQuote(machine.executables.bash)} ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} mark-done FORMAT_TRINETX ${stateArgs(paths, machine)}
    elif [[ "\$state_rc" -eq 10 ]]; then
        echo "FORMAT_TRINETX fresh or accepted; wrapper not run."
    else
        echo "FORMAT_TRINETX blocked or helper error; wrapper not run." >&2
        exit "\$state_rc"
    fi

    touch format_trinetx.complete
    """
}

process DUPLICATE_CHECK {
    label 'etl'
    tag 'DUPLICATE_CHECK'
    cache false

    input:
    val paths
    val machine
    path upstream_marker

    output:
    path 'duplicate_check.complete'

    when:
    shouldRunStep('DUPLICATE_CHECK')

    script:
    """
    mkdir -p ${shellQuote(paths.state_dir)} ${shellQuote(paths.nextflow_logs_dir)}

    set +e
    ${shellQuote(machine.executables.bash)} ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} should-run DUPLICATE_CHECK ${stateArgs(paths, machine)}
    state_rc=\$?
    set -e

    if [[ "\$state_rc" -eq 0 ]]; then
        set +e
        env ${machineEnvironment('duplicate_check', machine)} \\
        TNX_DIR=${shellQuote(paths.formatted_dir)} \\
        LOG_DIR=${shellQuote(paths.logs_dir)} \\
        TEMP_BASE=${shellQuote(paths.temp_dir)} \\
        DUCKDB_BIN=${shellQuote(machine.executables.duckdb)} \\
        SQL_FILE=${shellQuote(paths.sql_dir + '/trinetx_duplicate_check.sql')} \\
        ${shellQuote(machine.executables.bash)} ${shellQuote(paths.etl_dir + '/run_trinetx_duplicate_check.sh')}
        step_rc=\$?
        set -e

        if [[ "\$step_rc" -ne 0 ]]; then
            ${shellQuote(machine.executables.bash)} ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} mark-failed DUPLICATE_CHECK ${stateArgs(paths, machine)} --exit-status "\$step_rc" --reason "wrapper failed with exit status \$step_rc"
            exit "\$step_rc"
        fi

        ${shellQuote(machine.executables.bash)} ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} mark-done DUPLICATE_CHECK ${stateArgs(paths, machine)}
    elif [[ "\$state_rc" -eq 10 ]]; then
        echo "DUPLICATE_CHECK fresh or accepted; wrapper not run."
    else
        echo "DUPLICATE_CHECK blocked or helper error; wrapper not run." >&2
        exit "\$state_rc"
    fi

    touch duplicate_check.complete
    """
}

process DEDUPLICATION {
    label 'etl'
    tag 'DEDUPLICATION'
    cache false

    input:
    val paths
    val machine
    val deduplicationPlan
    path upstream_marker

    output:
    path 'deduplication.complete'

    when:
    shouldRunStep('DEDUPLICATION')

    script:
    """
    mkdir -p ${shellQuote(paths.state_dir)} ${shellQuote(paths.nextflow_logs_dir)}

    set +e
    ${shellQuote(machine.executables.bash)} ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} should-run DEDUPLICATION ${stateArgs(paths, machine)}
    state_rc=\$?
    set -e

    if [[ "\$state_rc" -eq 0 ]]; then
        set +e
        env ${machineEnvironment('deduplication', machine)} \\
        DEDUPLICATION_PLAN_JSON=${shellQuote(groovy.json.JsonOutput.toJson(deduplicationPlan))} \\
        TNX_DIR=${shellQuote(paths.formatted_dir)} \\
        LOG_DIR=${shellQuote(paths.logs_dir)} \\
        TEMP_BASE=${shellQuote(paths.temp_dir)} \\
        DUCKDB_BIN=${shellQuote(machine.executables.duckdb)} \\
        SQL_FILE=${shellQuote(paths.sql_dir + '/trinetx_deduplication.sql')} \\
        ${shellQuote(machine.executables.bash)} ${shellQuote(paths.etl_dir + '/run_trinetx_deduplication.sh')}
        step_rc=\$?
        set -e

        if [[ "\$step_rc" -ne 0 ]]; then
            ${shellQuote(machine.executables.bash)} ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} mark-failed DEDUPLICATION ${stateArgs(paths, machine)} --exit-status "\$step_rc" --reason "wrapper failed with exit status \$step_rc"
            exit "\$step_rc"
        fi

        ${shellQuote(machine.executables.bash)} ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} mark-done DEDUPLICATION ${stateArgs(paths, machine)}
    elif [[ "\$state_rc" -eq 10 ]]; then
        echo "DEDUPLICATION fresh or accepted; wrapper not run."
    else
        echo "DEDUPLICATION blocked or helper error; wrapper not run." >&2
        exit "\$state_rc"
    fi

    touch deduplication.complete
    """
}

process BUILD_CDM {
    label 'etl'
    tag 'BUILD_CDM'
    cache false

    input:
    val paths
    val machine
    val policies
    path upstream_marker

    output:
    path 'build_cdm.complete'

    when:
    shouldRunStep('BUILD_CDM')

    script:
    """
    mkdir -p ${shellQuote(paths.state_dir)} ${shellQuote(paths.nextflow_logs_dir)}

    set +e
    ${shellQuote(machine.executables.bash)} ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} should-run BUILD_CDM ${stateArgs(paths, machine)}
    state_rc=\$?
    set -e

    if [[ "\$state_rc" -eq 0 ]]; then
        set +e
        env ${machineEnvironment('build_cdm', machine)} ${policyEnvironment(policies, 'build_cdm')} \\
        TNX_DIR=${shellQuote(paths.formatted_dir)} \\
        OUT_DIR=${shellQuote(paths.omop_dir)} \\
        VOCAB_DIR=${shellQuote(paths.vocab_dir)} \\
        LOG_DIR=${shellQuote(paths.logs_dir)} \\
        TEMP_BASE=${shellQuote(paths.temp_dir)} \\
        DUCKDB_BIN=${shellQuote(machine.executables.duckdb)} \\
        SQL_FILE=${shellQuote(paths.sql_dir + '/build_cdm.sql')} \\
        ${shellQuote(machine.executables.bash)} ${shellQuote(paths.etl_dir + '/run_build_cdm.sh')}
        step_rc=\$?
        set -e

        if [[ "\$step_rc" -ne 0 ]]; then
            ${shellQuote(machine.executables.bash)} ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} mark-failed BUILD_CDM ${stateArgs(paths, machine)} --exit-status "\$step_rc" --reason "wrapper failed with exit status \$step_rc"
            exit "\$step_rc"
        fi

        ${shellQuote(machine.executables.bash)} ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} mark-done BUILD_CDM ${stateArgs(paths, machine)}
    elif [[ "\$state_rc" -eq 10 ]]; then
        echo "BUILD_CDM fresh or accepted; wrapper not run."
    else
        echo "BUILD_CDM blocked or helper error; wrapper not run." >&2
        exit "\$state_rc"
    fi

    touch build_cdm.complete
    """
}

process FINAL_OMOP_BUILD {
    label 'etl'
    tag 'FINAL_OMOP_BUILD'
    cache false

    input:
    val paths
    val machine
    val policies
    val cohort
    path upstream_marker

    output:
    path 'final_omop_build.complete'

    when:
    shouldRunStep('FINAL_OMOP_BUILD')

    script:
    """
    mkdir -p ${shellQuote(paths.state_dir)} ${shellQuote(paths.nextflow_logs_dir)}

    set +e
    ${shellQuote(machine.executables.bash)} ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} should-run FINAL_OMOP_BUILD ${stateArgs(paths, machine)}
    state_rc=\$?
    set -e

    if [[ "\$state_rc" -eq 0 ]]; then
        set +e
        env ${machineEnvironment('final_omop_build', machine)} ${policyEnvironment(policies, 'final_omop_build')} ${cohortEnvironment(cohort)} \\
        RAW_DIR=${shellQuote(paths.raw_dir)} \\
        OMOP_DIR=${shellQuote(paths.omop_dir)} \\
        VOCAB_DIR=${shellQuote(paths.vocab_dir)} \\
        LOG_DIR=${shellQuote(paths.logs_dir)} \\
        TEMP_BASE=${shellQuote(paths.temp_dir)} \\
        DUCKDB_BIN=${shellQuote(machine.executables.duckdb)} \\
        SQL_FILE=${shellQuote(paths.sql_dir + '/final_omop_build.sql')} \\
        ${shellQuote(machine.executables.bash)} ${shellQuote(paths.etl_dir + '/run_final_omop_build.sh')}
        step_rc=\$?
        set -e

        if [[ "\$step_rc" -ne 0 ]]; then
            ${shellQuote(machine.executables.bash)} ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} mark-failed FINAL_OMOP_BUILD ${stateArgs(paths, machine)} --exit-status "\$step_rc" --reason "wrapper failed with exit status \$step_rc"
            exit "\$step_rc"
        fi

        ${shellQuote(machine.executables.bash)} ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} mark-done FINAL_OMOP_BUILD ${stateArgs(paths, machine)}
    elif [[ "\$state_rc" -eq 10 ]]; then
        echo "FINAL_OMOP_BUILD fresh or accepted; wrapper not run."
    else
        echo "FINAL_OMOP_BUILD blocked or helper error; wrapper not run." >&2
        exit "\$state_rc"
    fi

    touch final_omop_build.complete
    """
}

process OMOP_DQD {
    label 'etl'
    tag 'OMOP_DQD'
    cache false

    input:
    val paths
    val machine
    path upstream_marker

    output:
    path 'omop_dqd.complete'

    when:
    shouldRunStep('OMOP_DQD')

    script:
    """
    mkdir -p ${shellQuote(paths.state_dir)} ${shellQuote(paths.nextflow_logs_dir)}

    set +e
    ${shellQuote(machine.executables.bash)} ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} should-run OMOP_DQD ${stateArgs(paths, machine)}
    state_rc=\$?
    set -e

    if [[ "\$state_rc" -eq 0 ]]; then
        set +e
        env ${machineEnvironment('omop_dqd', machine)} \\
        OMOP_DIR=${shellQuote(paths.omop_dir)} \\
        LOG_DIR=${shellQuote(paths.logs_dir)} \\
        TEMP_BASE=${shellQuote(paths.temp_dir)} \\
        DQD_OUTPUT_DIR=${shellQuote(paths.dqd_output_dir)} \\
        R_SCRIPT=${shellQuote(paths.r_dir + '/omop_data_quality_check.R')} \\
        ${shellQuote(machine.executables.bash)} ${shellQuote(paths.etl_dir + '/run_omop_data_quality_check.sh')}
        step_rc=\$?
        set -e

        if [[ "\$step_rc" -ne 0 ]]; then
            ${shellQuote(machine.executables.bash)} ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} mark-failed OMOP_DQD ${stateArgs(paths, machine)} --exit-status "\$step_rc" --reason "wrapper failed with exit status \$step_rc"
            exit "\$step_rc"
        fi

        ${shellQuote(machine.executables.bash)} ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} mark-done OMOP_DQD ${stateArgs(paths, machine)}
    elif [[ "\$state_rc" -eq 10 ]]; then
        echo "OMOP_DQD fresh or accepted; wrapper not run."
    else
        echo "OMOP_DQD blocked or helper error; wrapper not run." >&2
        exit "\$state_rc"
    fi

    touch omop_dqd.complete
    """
}

workflow {
    def configuration = snapshotConfiguration()
    def paths = configuration.paths
    def machine = configuration.machine
    def policies = configuration.policies
    def cohort = configuration.cohort
    def deduplicationPlan = configuration.deduplicationPlan
    validateParams()

    if (params.mode.toString() == 'plan') {
        PLAN_STATE(paths, machine)
    } else if (params.mode.toString() == 'accept') {
        ACCEPT_STATE(paths, machine)
    } else if (params.mode.toString() == 'execute') {
        raw_dedup_done = RAW_DEDUP(paths, machine)
        format_done = FORMAT_TRINETX(paths, machine, policies, raw_dedup_done)
        duplicate_check_done = DUPLICATE_CHECK(paths, machine, format_done)
        deduplication_done = DEDUPLICATION(paths, machine, deduplicationPlan, duplicate_check_done)
        build_cdm_done = BUILD_CDM(paths, machine, policies, deduplication_done)
        final_omop_done = FINAL_OMOP_BUILD(paths, machine, policies, cohort, build_cdm_done)
        OMOP_DQD(paths, machine, final_omop_done)
    }
}
