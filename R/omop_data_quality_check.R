#!/usr/bin/env Rscript

# OMOP Data Quality Dashboard runner for the TriNetX DuckDB CDM.
#
# Runs OHDSI DataQualityDashboard against the final OMOP database. DQD reads
# DuckDB in parallel and writes JSON/CSV first; the CSV is imported to the
# DuckDB results schema only after the parallel checks finish.
# Runtime paths are supplied by the Nextflow wrapper.

options(warn = 1)

stamp <- format(Sys.time(), "%Y-%m-%d_%H%M%S")

get_env <- function(name, default = NULL) {
  value <- Sys.getenv(name, unset = NA_character_)
  if (is.na(value) || !nzchar(value)) {
    if (is.null(default)) stop("Missing required environment variable: ", name)
    return(default)
  }
  value
}


log_msg <- function(...) {
  cat(sprintf("[%s] %s\n", format(Sys.time(), "%Y-%m-%dT%H:%M:%S%z"), paste(..., collapse = "")))
  flush.console()
}

db_file <- get_env("DB_FILE")
phase <- get_env("DQD_PHASE", "all")
if (!phase %in% c("checks", "import", "all")) stop("Invalid DQD_PHASE")
output_folder <- get_env("DQD_OUTPUT_DIR")
log_dir <- get_env("LOG_DIR")

cdm_schema <- get_env("CDM_SCHEMA", "cdm")
vocab_schema <- get_env("VOCAB_SCHEMA", "vocab")
cohort_schema <- get_env("COHORT_SCHEMA", "cohort")
results_schema <- get_env("RESULTS_SCHEMA", "dqd_results")
results_table <- get_env("RESULTS_TABLE", "dqdashboard_results")

dqd_threads <- as.integer(get_env("DQD_THREADS"))
duckdb_threads <- as.integer(get_env("DUCKDB_THREADS"))
memory_limit <- get_env("DUCKDB_MEMORY_LIMIT")
max_temp_size <- get_env("DUCKDB_MAX_TEMP_SIZE")
temp_dir <- get_env("TEMP_DIR")

run_id <- get_env("RUN_ID", sprintf("dqd_%s_%s", stamp, Sys.getpid()))

json_file <- get_env("DQD_JSON_FILE", file.path(output_folder, sprintf("dqd_results_%s.json", run_id)))
csv_file <- get_env("DQD_CSV_FILE", file.path(output_folder, sprintf("dqd_results_%s.csv", run_id)))
extension_dir <- get_env("DUCKDB_EXTENSION_DIR", file.path(output_folder, "duckdb_extensions"))
dqd_output_file <- basename(json_file)
dqd_csv_file <- basename(csv_file)

for (path in c(output_folder, log_dir, temp_dir, extension_dir)) {
  dir.create(path, recursive = TRUE, showWarnings = FALSE)
}

if (!file.exists(db_file)) {
  stop("Database file not found: ", db_file)
}

Sys.setenv(DUCKDB_EXTENSION_DIRECTORY = extension_dir)

suppressPackageStartupMessages({
  library(DatabaseConnector)
  if (phase != "import") library(DataQualityDashboard)
})

quote_ident <- function(x) {
  paste0('"', gsub('"', '""', x, fixed = TRUE), '"')
}

quote_string <- function(x) {
  paste0("'", gsub("'", "''", x, fixed = TRUE), "'")
}

safe_disconnect <- function(connection) {
  if (!is.null(connection)) {
    tryCatch(
      DatabaseConnector::disconnect(connection),
      error = function(e) log_msg("Disconnect warning: ", conditionMessage(e))
    )
  }
}

duckdb_config <- list(
  threads = as.character(duckdb_threads),
  memory_limit = memory_limit,
  temp_directory = temp_dir,
  max_temp_directory_size = max_temp_size,
  preserve_insertion_order = "false",
  extension_directory = normalizePath(extension_dir, mustWork = TRUE)
)

if (phase != "import") {
  # Install through a disposable connection before opening the published DB
  # read-only. Fail here rather than turning date checks into DQD error rows.
  setup_conn <- DBI::dbConnect(duckdb::duckdb(config = duckdb_config), dbdir = ":memory:")
  tryCatch({
    DBI::dbExecute(setup_conn, "INSTALL icu")
    DBI::dbExecute(setup_conn, "LOAD icu")
  }, finally = DBI::dbDisconnect(setup_conn, shutdown = TRUE))
}

connection_details <- DatabaseConnector::createDbiConnectionDetails(
  dbms = "duckdb",
  drv = duckdb::duckdb(config = duckdb_config),
  dbdir = normalizePath(db_file, mustWork = TRUE),
  read_only = phase == "checks",
  bigint = "integer64"
)

log_msg("db_file=", db_file)
log_msg("cdm_schema=", cdm_schema, " vocab_schema=", vocab_schema, " cohort_schema=", cohort_schema, " results_schema=", results_schema)
log_msg("dqd_threads=", dqd_threads, " duckdb_threads=", duckdb_threads, " memory_limit=", memory_limit, " temp_dir=", temp_dir)
log_msg("output_folder=", output_folder)

if (phase != "import") {
  metadata_conn <- DatabaseConnector::connect(connection_details)
  on.exit(safe_disconnect(metadata_conn), add = TRUE, after = FALSE)

  source_sql <- sprintf(
    "SELECT cdm_source_name, cdm_version FROM %s.cdm_source LIMIT 1",
    quote_ident(cdm_schema)
  )
  source_info <- DatabaseConnector::querySql(metadata_conn, source_sql)
  safe_disconnect(metadata_conn)
  metadata_conn <- NULL
  if (nrow(source_info) < 1) {
    stop("No row found in ", cdm_schema, ".cdm_source")
  }
  names(source_info) <- tolower(names(source_info))

  cdm_source_name <- get_env("CDM_SOURCE_NAME", as.character(source_info$cdm_source_name[1]))
  cdm_version <- get_env("CDM_VERSION", as.character(source_info$cdm_version[1]))
  if (!cdm_version %in% c("5.2", "5.3", "5.4")) {
    stop("Unsupported CDM_VERSION for DQD: ", cdm_version)
  }

  log_msg("cdm_source_name=", cdm_source_name)
  log_msg("cdm_version=", cdm_version)
  log_msg("results_table=", results_schema, ".", results_table)
  log_msg("json_file=", json_file)
  log_msg("csv_file=", csv_file)
  log_msg("DQD process fanout=", dqd_threads, "; DuckDB SQL threads=", duckdb_threads, "; CSV is imported to DB after completion")
  log_msg("Starting DataQualityDashboard::executeDqChecks")

  started <- Sys.time()
  result <- DataQualityDashboard::executeDqChecks(
    connectionDetails = connection_details,
    cdmDatabaseSchema = cdm_schema,
    resultsDatabaseSchema = results_schema,
    vocabDatabaseSchema = vocab_schema,
    cohortDatabaseSchema = cohort_schema,
    cdmSourceName = cdm_source_name,
    numThreads = dqd_threads,
    sqlOnly = FALSE,
    outputFolder = output_folder,
    outputFile = dqd_output_file,
    verboseMode = FALSE,
    writeToTable = FALSE,
    writeToCsv = TRUE,
    csvFile = dqd_csv_file,
    checkLevels = c("TABLE", "FIELD", "CONCEPT"),
    checkSeverity = c("fatal", "convention", "characterization"),
    cdmVersion = cdm_version
  )

  elapsed <- difftime(Sys.time(), started, units = "mins")
  log_msg("DQD complete; elapsed_minutes=", sprintf("%.2f", as.numeric(elapsed)))
  log_msg("DQD returned object_class=", paste(class(result), collapse = ","))
  invisible(gc())
  if (!file.exists(json_file) || !file.exists(csv_file)) {
    stop("DQD JSON/CSV output pair is incomplete")
  }
}

if (phase != "checks") {
  if (!file.exists(csv_file)) {
    stop("DQD CSV output not found: ", csv_file)
  }

  write_connection_details <- connection_details
  write_conn <- DatabaseConnector::connect(write_connection_details)
  on.exit(safe_disconnect(write_conn), add = TRUE, after = FALSE)

  DatabaseConnector::executeSql(write_conn, paste("CREATE SCHEMA IF NOT EXISTS", quote_ident(results_schema)))
  load_sql <- sprintf(
    "CREATE OR REPLACE TABLE %s.%s AS SELECT * FROM read_csv_auto(%s, header = true)",
    quote_ident(results_schema),
    quote_ident(results_table),
    quote_string(csv_file)
  )
  DatabaseConnector::executeSql(write_conn, load_sql)
  safe_disconnect(write_conn)
  write_conn <- NULL
  log_msg("Imported DQD CSV to ", results_schema, ".", results_table)
}
