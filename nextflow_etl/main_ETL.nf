#!/usr/bin/env nextflow

nextflow.enable.dsl = 2

// Declare dependent defaults after Nextflow has loaded user parameter overrides.
params.dedup_csv_dir = "${params.output_root}/dedup"
params.formatted_dir = "${params.output_root}/formatted"
params.omop_dir = "${params.output_root}/OMOP"
params.dqd_output_dir = "${params.omop_dir}/DQD"
params.logs_dir = "${params.output_root}/logs"
params.nextflow_dir = "${params.output_root}/nextflow"
params.state_dir = "${params.nextflow_dir}/state"
params.nextflow_work_dir = "${params.nextflow_dir}/work"
params.nextflow_cache_dir = "${params.nextflow_dir}/.nextflow"
params.nextflow_logs_dir = "${params.nextflow_dir}/logs"
params.temp_dir = "${params.output_root}/tmp"

// Resolve directory strings without reading or creating their contents.
def resolveDirectoryPaths(settings, callerDir) {
    def names = [
        'project_dir', 'etl_dir', 'sql_dir', 'r_dir', 'vocab_dir', 'raw_dir',
        'output_root', 'dedup_csv_dir', 'formatted_dir', 'omop_dir',
        'dqd_output_dir', 'logs_dir', 'nextflow_dir', 'state_dir',
        'nextflow_work_dir', 'nextflow_cache_dir', 'nextflow_logs_dir', 'temp_dir'
    ]
    def base = java.nio.file.Paths.get(callerDir.toString())
    names.collectEntries { name ->
        def value = settings[name]
        if (value == null || value.toString().trim() in ['', 'true', 'false']) {
            throw new IllegalArgumentException("--${name} requires a directory path")
        }
        [(name): base.resolve(value.toString()).normalize().toString()]
    }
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

def stateArgs(paths) {
    def options = paths.collectEntries { name, value ->
        def option = [logs_dir: 'wrapper-logs-dir', nextflow_logs_dir: 'logs-dir']
            .get(name, name.replace('_', '-'))
        [(option): value]
    }
    options['duckdb-bin'] = params.duckdb_bin
    options.collect { name, value -> "--${name} ${shellQuote(value)}" }.join(' ')
}

// Resolve existing ancestors too, so symlink aliases cannot bypass conflict checks.
def canonicalDirectory(value) {
    def path = java.nio.file.Paths.get(value)
    if (java.nio.file.Files.exists(path)) return path.toRealPath()
    def parent = path.getParent()
    parent == null ? path : canonicalDirectory(parent.toString()).resolve(path.getFileName())
}

def validateDirectories(paths) {
    // Nextflow embeds its work path in generated shell scripts.
    if (['$', '`', '"', '\\', '\n', '\r'].any { paths.nextflow_work_dir.contains(it) }) {
        throw new IllegalArgumentException('Unsupported shell character in --nextflow_work_dir; set --nextflow_dir to a plain directory path')
    }
    def resolved = paths.collectEntries { name, value -> [(name): canonicalDirectory(value)] }
    def sources = ['raw_dir', 'vocab_dir', 'etl_dir', 'sql_dir', 'r_dir']
    def destinations = paths.keySet().findAll { !sources.contains(it) && it != 'project_dir' }
    destinations.each { name ->
        def path = resolved[name]
        sources.each { source ->
            if (path.startsWith(resolved[source]) || resolved[source].startsWith(path)) {
                throw new IllegalArgumentException("--${name} overlaps --${source}")
            }
        }
        if (java.nio.file.Files.exists(path) && !java.nio.file.Files.isDirectory(path)) {
            throw new IllegalArgumentException("--${name} is not a directory: ${paths[name]}")
        }
        destinations.findAll { it != name }.each { other ->
            def allowedChild = name == 'output_root' ||
                (name == 'omop_dir' && other == 'dqd_output_dir') ||
                (name == 'nextflow_dir' && other in ['state_dir', 'nextflow_work_dir', 'nextflow_cache_dir', 'nextflow_logs_dir'])
            if (resolved[other].startsWith(path) && (resolved[other] == path || !allowedChild)) {
                throw new IllegalArgumentException("--${name} conflicts with --${other}")
            }
        }
    }
    resolved.each { name, path -> paths[name] = path.toString() }
    if (params.mode.toString() == 'execute') {
        def required = ['raw_dir', 'etl_dir']
        if (shouldRunStep('FORMAT_TRINETX')) required.add('sql_dir')
        if (shouldRunStep('BUILD_CDM')) required.add('vocab_dir')
        if (shouldRunStep('OMOP_DQD')) required.add('r_dir')
        required.each { name ->
            if (!java.nio.file.Files.isDirectory(resolved[name]) || !java.nio.file.Files.isReadable(resolved[name])) {
                throw new IllegalArgumentException("Missing or unreadable --${name}: ${paths[name]}")
            }
        }
    }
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

    output:
    path 'plan.complete'

    script:
    """
    mkdir -p ${shellQuote(paths.state_dir)} ${shellQuote(paths.nextflow_logs_dir)}

    ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} plan ${stateArgs(paths)}

    touch plan.complete
    """
}

process ACCEPT_STATE {
    tag 'accept'
    debug true
    cache false

    input:
    val paths

    output:
    path 'accept.complete'

    script:
    """
    mkdir -p ${shellQuote(paths.state_dir)} ${shellQuote(paths.nextflow_logs_dir)}

    ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} accept \\
        ${stateArgs(paths)} \\
        --steps ${shellQuote(params.steps)} \\
        --reason ${shellQuote(params.reason)}

    touch accept.complete
    """
}

process RAW_DEDUP {
    tag 'RAW_DEDUP'
    cache false

    input:
    val paths

    output:
    path 'raw_dedup.complete'

    when:
    shouldRunStep('RAW_DEDUP')

    script:
    """
    mkdir -p ${shellQuote(paths.state_dir)} ${shellQuote(paths.nextflow_logs_dir)}

    set +e
    ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} should-run RAW_DEDUP ${stateArgs(paths)}
    state_rc=\$?
    set -e

    if [[ "\$state_rc" -eq 0 ]]; then
        set +e
        RAW_DIR=${shellQuote(paths.raw_dir)} \\
        OUT_DIR=${shellQuote(paths.dedup_csv_dir)} \\
        LOG_DIR=${shellQuote(paths.logs_dir)} \\
        TEMP_BASE=${shellQuote(paths.temp_dir)} \\
        bash ${shellQuote(paths.etl_dir + '/dedup_trinetx.sh')}
        step_rc=\$?
        set -e

        if [[ "\$step_rc" -ne 0 ]]; then
            ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} mark-failed RAW_DEDUP ${stateArgs(paths)} --exit-status "\$step_rc" --reason "wrapper failed with exit status \$step_rc"
            exit "\$step_rc"
        fi

        ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} mark-done RAW_DEDUP ${stateArgs(paths)}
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
    tag 'FORMAT_TRINETX'
    cache false

    input:
    val paths
    path upstream_marker

    output:
    path 'format_trinetx.complete'

    when:
    shouldRunStep('FORMAT_TRINETX')

    script:
    """
    mkdir -p ${shellQuote(paths.state_dir)} ${shellQuote(paths.nextflow_logs_dir)}

    set +e
    ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} should-run FORMAT_TRINETX ${stateArgs(paths)}
    state_rc=\$?
    set -e

    if [[ "\$state_rc" -eq 0 ]]; then
        set +e
        IN_DIR=${shellQuote(paths.dedup_csv_dir)} \\
        OUT_DIR=${shellQuote(paths.formatted_dir)} \\
        LOG_DIR=${shellQuote(paths.logs_dir)} \\
        TEMP_BASE=${shellQuote(paths.temp_dir)} \\
        DUCKDB_BIN=${shellQuote(params.duckdb_bin)} \\
        SQL_FILE=${shellQuote(paths.sql_dir + '/format_trinetx.sql')} \\
        bash ${shellQuote(paths.etl_dir + '/run_format_trinetx.sh')}
        step_rc=\$?
        set -e

        if [[ "\$step_rc" -ne 0 ]]; then
            ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} mark-failed FORMAT_TRINETX ${stateArgs(paths)} --exit-status "\$step_rc" --reason "wrapper failed with exit status \$step_rc"
            exit "\$step_rc"
        fi

        ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} mark-done FORMAT_TRINETX ${stateArgs(paths)}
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
    tag 'DUPLICATE_CHECK'
    cache false

    input:
    val paths
    path upstream_marker

    output:
    path 'duplicate_check.complete'

    when:
    shouldRunStep('DUPLICATE_CHECK')

    script:
    """
    mkdir -p ${shellQuote(paths.state_dir)} ${shellQuote(paths.nextflow_logs_dir)}

    set +e
    ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} should-run DUPLICATE_CHECK ${stateArgs(paths)}
    state_rc=\$?
    set -e

    if [[ "\$state_rc" -eq 0 ]]; then
        set +e
        TNX_DIR=${shellQuote(paths.formatted_dir)} \\
        LOG_DIR=${shellQuote(paths.logs_dir)} \\
        TEMP_BASE=${shellQuote(paths.temp_dir)} \\
        DUCKDB_BIN=${shellQuote(params.duckdb_bin)} \\
        SQL_FILE=${shellQuote(paths.sql_dir + '/trinetx_duplicate_check.sql')} \\
        bash ${shellQuote(paths.etl_dir + '/run_trinetx_duplicate_check.sh')}
        step_rc=\$?
        set -e

        if [[ "\$step_rc" -ne 0 ]]; then
            ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} mark-failed DUPLICATE_CHECK ${stateArgs(paths)} --exit-status "\$step_rc" --reason "wrapper failed with exit status \$step_rc"
            exit "\$step_rc"
        fi

        ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} mark-done DUPLICATE_CHECK ${stateArgs(paths)}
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
    tag 'DEDUPLICATION'
    cache false

    input:
    val paths
    path upstream_marker

    output:
    path 'deduplication.complete'

    when:
    shouldRunStep('DEDUPLICATION')

    script:
    """
    mkdir -p ${shellQuote(paths.state_dir)} ${shellQuote(paths.nextflow_logs_dir)}

    set +e
    ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} should-run DEDUPLICATION ${stateArgs(paths)}
    state_rc=\$?
    set -e

    if [[ "\$state_rc" -eq 0 ]]; then
        set +e
        TNX_DIR=${shellQuote(paths.formatted_dir)} \\
        LOG_DIR=${shellQuote(paths.logs_dir)} \\
        TEMP_BASE=${shellQuote(paths.temp_dir)} \\
        DUCKDB_BIN=${shellQuote(params.duckdb_bin)} \\
        SQL_FILE=${shellQuote(paths.sql_dir + '/trinetx_deduplication.sql')} \\
        bash ${shellQuote(paths.etl_dir + '/run_trinetx_deduplication.sh')}
        step_rc=\$?
        set -e

        if [[ "\$step_rc" -ne 0 ]]; then
            ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} mark-failed DEDUPLICATION ${stateArgs(paths)} --exit-status "\$step_rc" --reason "wrapper failed with exit status \$step_rc"
            exit "\$step_rc"
        fi

        ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} mark-done DEDUPLICATION ${stateArgs(paths)}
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
    tag 'BUILD_CDM'
    cache false

    input:
    val paths
    path upstream_marker

    output:
    path 'build_cdm.complete'

    when:
    shouldRunStep('BUILD_CDM')

    script:
    """
    mkdir -p ${shellQuote(paths.state_dir)} ${shellQuote(paths.nextflow_logs_dir)}

    set +e
    ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} should-run BUILD_CDM ${stateArgs(paths)}
    state_rc=\$?
    set -e

    if [[ "\$state_rc" -eq 0 ]]; then
        set +e
        TNX_DIR=${shellQuote(paths.formatted_dir)} \\
        OUT_DIR=${shellQuote(paths.omop_dir)} \\
        VOCAB_DIR=${shellQuote(paths.vocab_dir)} \\
        LOG_DIR=${shellQuote(paths.logs_dir)} \\
        TEMP_BASE=${shellQuote(paths.temp_dir)} \\
        DUCKDB_BIN=${shellQuote(params.duckdb_bin)} \\
        SQL_FILE=${shellQuote(paths.sql_dir + '/build_cdm.sql')} \\
        bash ${shellQuote(paths.etl_dir + '/run_build_cdm.sh')}
        step_rc=\$?
        set -e

        if [[ "\$step_rc" -ne 0 ]]; then
            ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} mark-failed BUILD_CDM ${stateArgs(paths)} --exit-status "\$step_rc" --reason "wrapper failed with exit status \$step_rc"
            exit "\$step_rc"
        fi

        ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} mark-done BUILD_CDM ${stateArgs(paths)}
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
    tag 'FINAL_OMOP_BUILD'
    cache false

    input:
    val paths
    path upstream_marker

    output:
    path 'final_omop_build.complete'

    when:
    shouldRunStep('FINAL_OMOP_BUILD')

    script:
    """
    mkdir -p ${shellQuote(paths.state_dir)} ${shellQuote(paths.nextflow_logs_dir)}

    set +e
    ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} should-run FINAL_OMOP_BUILD ${stateArgs(paths)}
    state_rc=\$?
    set -e

    if [[ "\$state_rc" -eq 0 ]]; then
        set +e
        RAW_DIR=${shellQuote(paths.raw_dir)} \\
        OMOP_DIR=${shellQuote(paths.omop_dir)} \\
        VOCAB_DIR=${shellQuote(paths.vocab_dir)} \\
        LOG_DIR=${shellQuote(paths.logs_dir)} \\
        TEMP_BASE=${shellQuote(paths.temp_dir)} \\
        DUCKDB_BIN=${shellQuote(params.duckdb_bin)} \\
        SQL_FILE=${shellQuote(paths.sql_dir + '/final_omop_build.sql')} \\
        bash ${shellQuote(paths.etl_dir + '/run_final_omop_build.sh')}
        step_rc=\$?
        set -e

        if [[ "\$step_rc" -ne 0 ]]; then
            ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} mark-failed FINAL_OMOP_BUILD ${stateArgs(paths)} --exit-status "\$step_rc" --reason "wrapper failed with exit status \$step_rc"
            exit "\$step_rc"
        fi

        ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} mark-done FINAL_OMOP_BUILD ${stateArgs(paths)}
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
    tag 'OMOP_DQD'
    cache false

    input:
    val paths
    path upstream_marker

    output:
    path 'omop_dqd.complete'

    when:
    shouldRunStep('OMOP_DQD')

    script:
    """
    mkdir -p ${shellQuote(paths.state_dir)} ${shellQuote(paths.nextflow_logs_dir)}

    set +e
    ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} should-run OMOP_DQD ${stateArgs(paths)}
    state_rc=\$?
    set -e

    if [[ "\$state_rc" -eq 0 ]]; then
        set +e
        OMOP_DIR=${shellQuote(paths.omop_dir)} \\
        LOG_DIR=${shellQuote(paths.logs_dir)} \\
        TEMP_BASE=${shellQuote(paths.temp_dir)} \\
        DQD_OUTPUT_DIR=${shellQuote(paths.dqd_output_dir)} \\
        R_SCRIPT=${shellQuote(paths.r_dir + '/omop_data_quality_check.R')} \\
        bash ${shellQuote(paths.etl_dir + '/run_omop_data_quality_check.sh')}
        step_rc=\$?
        set -e

        if [[ "\$step_rc" -ne 0 ]]; then
            ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} mark-failed OMOP_DQD ${stateArgs(paths)} --exit-status "\$step_rc" --reason "wrapper failed with exit status \$step_rc"
            exit "\$step_rc"
        fi

        ${shellQuote(paths.project_dir + '/bin/etl_state_check.sh')} mark-done OMOP_DQD ${stateArgs(paths)}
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
    def paths = resolveDirectoryPaths(params, launchDir)
    validateParams()
    validateDirectories(paths)

    // The launcher resolves native engine paths before starting the actual run.
    def pathReport = System.getenv('ETL_RESOLVE_PATHS')
    if (pathReport) {
        new File(pathReport).withWriter('UTF-8') { writer ->
            [paths.nextflow_work_dir, paths.nextflow_cache_dir, paths.nextflow_logs_dir].each { path ->
                writer.write(path)
                writer.write(0)
            }
        }
    } else if (params.mode.toString() == 'plan') {
        PLAN_STATE(paths)
    } else if (params.mode.toString() == 'accept') {
        ACCEPT_STATE(paths)
    } else if (params.mode.toString() == 'execute') {
        raw_dedup_done = RAW_DEDUP(paths)
        format_done = FORMAT_TRINETX(paths, raw_dedup_done)
        duplicate_check_done = DUPLICATE_CHECK(paths, format_done)
        deduplication_done = DEDUPLICATION(paths, duplicate_check_done)
        build_cdm_done = BUILD_CDM(paths, deduplication_done)
        final_omop_done = FINAL_OMOP_BUILD(paths, build_cdm_done)
        OMOP_DQD(paths, final_omop_done)
    }
}
