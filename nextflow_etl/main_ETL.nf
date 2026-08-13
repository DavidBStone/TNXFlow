#!/usr/bin/env nextflow

nextflow.enable.dsl = 2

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

def stateArgs() {
    return [
        "--project-dir \"${params.project_dir}\"",
        "--state-dir \"${params.state_dir}\"",
        "--logs-dir \"${params.nextflow_logs_dir}\"",
        "--wrapper-logs-dir \"${params.logs_dir}\"",
        "--etl-dir \"${params.etl_dir}\"",
        "--raw-dir \"${params.raw_dir}\"",
        "--dedup-csv-dir \"${params.dedup_csv_dir}\"",
        "--formatted-dir \"${params.formatted_dir}\"",
        "--omop-dir \"${params.omop_dir}\"",
        "--vocab-dir \"${params.vocab_dir}\"",
        "--duckdb-bin \"${params.duckdb_bin}\""
    ].join(' ')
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

    output:
    path 'plan.complete'

    script:
    """
    mkdir -p "${params.state_dir}" "${params.nextflow_logs_dir}"

    "${params.project_dir}/bin/etl_state_check.sh" plan ${stateArgs()}

    touch plan.complete
    """
}

process ACCEPT_STATE {
    tag 'accept'
    debug true
    cache false

    output:
    path 'accept.complete'

    script:
    """
    mkdir -p "${params.state_dir}" "${params.nextflow_logs_dir}"

    "${params.project_dir}/bin/etl_state_check.sh" accept \\
        ${stateArgs()} \\
        --steps "${params.steps}" \\
        --reason "${params.reason}"

    touch accept.complete
    """
}

process RAW_DEDUP {
    tag 'RAW_DEDUP'
    cache false

    output:
    path 'raw_dedup.complete'

    when:
    shouldRunStep('RAW_DEDUP')

    script:
    """
    mkdir -p "${params.state_dir}" "${params.nextflow_logs_dir}"

    set +e
    "${params.project_dir}/bin/etl_state_check.sh" should-run RAW_DEDUP ${stateArgs()}
    state_rc=\$?
    set -e

    if [[ "\$state_rc" -eq 0 ]]; then
        set +e
        RAW_DIR="${params.raw_dir}" \\
        OUT_DIR="${params.dedup_csv_dir}" \\
        LOG_DIR="${params.logs_dir}" \\
        bash "${params.etl_dir}/dedup_trinetx.sh"
        step_rc=\$?
        set -e

        if [[ "\$step_rc" -ne 0 ]]; then
            "${params.project_dir}/bin/etl_state_check.sh" mark-failed RAW_DEDUP ${stateArgs()} --exit-status "\$step_rc" --reason "wrapper failed with exit status \$step_rc"
            exit "\$step_rc"
        fi

        "${params.project_dir}/bin/etl_state_check.sh" mark-done RAW_DEDUP ${stateArgs()}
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
    path upstream_marker

    output:
    path 'format_trinetx.complete'

    when:
    shouldRunStep('FORMAT_TRINETX')

    script:
    """
    mkdir -p "${params.state_dir}" "${params.nextflow_logs_dir}"

    set +e
    "${params.project_dir}/bin/etl_state_check.sh" should-run FORMAT_TRINETX ${stateArgs()}
    state_rc=\$?
    set -e

    if [[ "\$state_rc" -eq 0 ]]; then
        set +e
        IN_DIR="${params.dedup_csv_dir}" \\
        OUT_DIR="${params.formatted_dir}" \\
        LOG_DIR="${params.logs_dir}" \\
        bash "${params.etl_dir}/run_format_trinetx.sh"
        step_rc=\$?
        set -e

        if [[ "\$step_rc" -ne 0 ]]; then
            "${params.project_dir}/bin/etl_state_check.sh" mark-failed FORMAT_TRINETX ${stateArgs()} --exit-status "\$step_rc" --reason "wrapper failed with exit status \$step_rc"
            exit "\$step_rc"
        fi

        "${params.project_dir}/bin/etl_state_check.sh" mark-done FORMAT_TRINETX ${stateArgs()}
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
    path upstream_marker

    output:
    path 'duplicate_check.complete'

    when:
    shouldRunStep('DUPLICATE_CHECK')

    script:
    """
    mkdir -p "${params.state_dir}" "${params.nextflow_logs_dir}"

    set +e
    "${params.project_dir}/bin/etl_state_check.sh" should-run DUPLICATE_CHECK ${stateArgs()}
    state_rc=\$?
    set -e

    if [[ "\$state_rc" -eq 0 ]]; then
        set +e
        TNX_DIR="${params.formatted_dir}" \\
        LOG_DIR="${params.logs_dir}" \\
        DUCKDB_BIN="${params.duckdb_bin}" \\
        bash "${params.etl_dir}/run_trinetx_duplicate_check.sh"
        step_rc=\$?
        set -e

        if [[ "\$step_rc" -ne 0 ]]; then
            "${params.project_dir}/bin/etl_state_check.sh" mark-failed DUPLICATE_CHECK ${stateArgs()} --exit-status "\$step_rc" --reason "wrapper failed with exit status \$step_rc"
            exit "\$step_rc"
        fi

        "${params.project_dir}/bin/etl_state_check.sh" mark-done DUPLICATE_CHECK ${stateArgs()}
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
    path upstream_marker

    output:
    path 'deduplication.complete'

    when:
    shouldRunStep('DEDUPLICATION')

    script:
    """
    mkdir -p "${params.state_dir}" "${params.nextflow_logs_dir}"

    set +e
    "${params.project_dir}/bin/etl_state_check.sh" should-run DEDUPLICATION ${stateArgs()}
    state_rc=\$?
    set -e

    if [[ "\$state_rc" -eq 0 ]]; then
        set +e
        TNX_DIR="${params.formatted_dir}" \\
        LOG_DIR="${params.logs_dir}" \\
        DUCKDB_BIN="${params.duckdb_bin}" \\
        bash "${params.etl_dir}/run_trinetx_deduplication.sh"
        step_rc=\$?
        set -e

        if [[ "\$step_rc" -ne 0 ]]; then
            "${params.project_dir}/bin/etl_state_check.sh" mark-failed DEDUPLICATION ${stateArgs()} --exit-status "\$step_rc" --reason "wrapper failed with exit status \$step_rc"
            exit "\$step_rc"
        fi

        "${params.project_dir}/bin/etl_state_check.sh" mark-done DEDUPLICATION ${stateArgs()}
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
    path upstream_marker

    output:
    path 'build_cdm.complete'

    when:
    shouldRunStep('BUILD_CDM')

    script:
    """
    mkdir -p "${params.state_dir}" "${params.nextflow_logs_dir}"

    set +e
    "${params.project_dir}/bin/etl_state_check.sh" should-run BUILD_CDM ${stateArgs()}
    state_rc=\$?
    set -e

    if [[ "\$state_rc" -eq 0 ]]; then
        set +e
        TNX_DIR="${params.formatted_dir}" \\
        OUT_DIR="${params.omop_dir}" \\
        VOCAB_DIR="${params.vocab_dir}" \\
        LOG_DIR="${params.logs_dir}" \\
        DUCKDB_BIN="${params.duckdb_bin}" \\
        bash "${params.etl_dir}/run_build_cdm.sh"
        step_rc=\$?
        set -e

        if [[ "\$step_rc" -ne 0 ]]; then
            "${params.project_dir}/bin/etl_state_check.sh" mark-failed BUILD_CDM ${stateArgs()} --exit-status "\$step_rc" --reason "wrapper failed with exit status \$step_rc"
            exit "\$step_rc"
        fi

        "${params.project_dir}/bin/etl_state_check.sh" mark-done BUILD_CDM ${stateArgs()}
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
    path upstream_marker

    output:
    path 'final_omop_build.complete'

    when:
    shouldRunStep('FINAL_OMOP_BUILD')

    script:
    """
    mkdir -p "${params.state_dir}" "${params.nextflow_logs_dir}"

    set +e
    "${params.project_dir}/bin/etl_state_check.sh" should-run FINAL_OMOP_BUILD ${stateArgs()}
    state_rc=\$?
    set -e

    if [[ "\$state_rc" -eq 0 ]]; then
        set +e
        ROOT_DIR="${params.root_dir}" \\
        RAW_DIR="${params.raw_dir}" \\
        OMOP_DIR="${params.omop_dir}" \\
        VOCAB_DIR="${params.vocab_dir}" \\
        LOG_DIR="${params.logs_dir}" \\
        DUCKDB_BIN="${params.duckdb_bin}" \\
        OVERWRITE_FINAL=1 \\
        BACKUP_EXISTING=1 \\
        bash "${params.etl_dir}/run_final_omop_build.sh"
        step_rc=\$?
        set -e

        if [[ "\$step_rc" -ne 0 ]]; then
            "${params.project_dir}/bin/etl_state_check.sh" mark-failed FINAL_OMOP_BUILD ${stateArgs()} --exit-status "\$step_rc" --reason "wrapper failed with exit status \$step_rc"
            exit "\$step_rc"
        fi

        "${params.project_dir}/bin/etl_state_check.sh" mark-done FINAL_OMOP_BUILD ${stateArgs()}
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
    path upstream_marker

    output:
    path 'omop_dqd.complete'

    when:
    shouldRunStep('OMOP_DQD')

    script:
    """
    mkdir -p "${params.state_dir}" "${params.nextflow_logs_dir}"

    set +e
    "${params.project_dir}/bin/etl_state_check.sh" should-run OMOP_DQD ${stateArgs()}
    state_rc=\$?
    set -e

    if [[ "\$state_rc" -eq 0 ]]; then
        set +e
        ROOT_DIR="${params.root_dir}" \\
        OMOP_DIR="${params.omop_dir}" \\
        LOG_DIR="${params.logs_dir}" \\
        bash "${params.etl_dir}/run_omop_data_quality_check.sh"
        step_rc=\$?
        set -e

        if [[ "\$step_rc" -ne 0 ]]; then
            "${params.project_dir}/bin/etl_state_check.sh" mark-failed OMOP_DQD ${stateArgs()} --exit-status "\$step_rc" --reason "wrapper failed with exit status \$step_rc"
            exit "\$step_rc"
        fi

        "${params.project_dir}/bin/etl_state_check.sh" mark-done OMOP_DQD ${stateArgs()}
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
    validateParams()

    if (params.mode.toString() == 'plan') {
        PLAN_STATE()
    } else if (params.mode.toString() == 'accept') {
        ACCEPT_STATE()
    } else if (params.mode.toString() == 'execute') {
        raw_dedup_done = RAW_DEDUP()
        format_done = FORMAT_TRINETX(raw_dedup_done)
        duplicate_check_done = DUPLICATE_CHECK(format_done)
        deduplication_done = DEDUPLICATION(duplicate_check_done)
        build_cdm_done = BUILD_CDM(deduplication_done)
        final_omop_done = FINAL_OMOP_BUILD(build_cdm_done)
        OMOP_DQD(final_omop_done)
    }
}
