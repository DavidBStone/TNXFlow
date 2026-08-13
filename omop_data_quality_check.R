#!/usr/bin/env Rscript

# OMOP Data Quality Dashboard runner for the TriNetX DuckDB CDM.
#
# Runs OHDSI DataQualityDashboard against the final OMOP database. DQD reads
# DuckDB in parallel and writes JSON/CSV first; the CSV is imported to the
# DuckDB results schema only after the parallel checks finish.
# Runtime paths are self-contained under /mnt/dev/sda1 except for the
# NVMe DuckDB temp/spill directory, which is removed after successful runs when
# this script created it.

options(warn = 1)

stamp <- format(Sys.time(), "%Y-%m-%d_%H%M%S")

get_env <- function(name, default) {
  value <- Sys.getenv(name, unset = NA_character_)
  if (is.na(value) || !nzchar(value)) default else value
}

as_int_env <- function(name, default) {
  value <- suppressWarnings(as.integer(get_env(name, as.character(default))))
  if (is.na(value) || value < 1L) default else value
}

log_msg <- function(...) {
  cat(sprintf("[%s] %s\n", format(Sys.time(), "%Y-%m-%dT%H:%M:%S%z"), paste(..., collapse = "")))
  flush.console()
}

root_dir <- get_env("ROOT_DIR", "/mnt/dev/sda1")
script_dir <- get_env("SCRIPT_DIR", file.path(root_dir, "ETL_scripts"))
omop_dir <- get_env("OMOP_DIR", file.path(root_dir, "OMOP"))
db_file <- get_env("DB_FILE", file.path(omop_dir, "Trinetx_OMOP_final.duckdb"))
output_folder <- get_env("DQD_OUTPUT_DIR", file.path(omop_dir, "DQD"))
log_dir <- get_env("LOG_DIR", file.path(script_dir, "logs"))

cdm_schema <- get_env("CDM_SCHEMA", "cdm")
vocab_schema <- get_env("VOCAB_SCHEMA", "vocab")
cohort_schema <- get_env("COHORT_SCHEMA", "cohort")
results_schema <- get_env("RESULTS_SCHEMA", "dqd_results")
results_table <- get_env("RESULTS_TABLE", "dqdashboard_results")

dqd_threads <- as_int_env("DQD_THREADS", 1L)
duckdb_threads <- as_int_env("DUCKDB_THREADS", as_int_env("THREADS", 48L))
memory_limit <- get_env("DUCKDB_MEMORY_LIMIT", get_env("MEM_LIMIT", "480GB"))
max_temp_size <- get_env("DUCKDB_MAX_TEMP_SIZE", get_env("MAX_TEMP_SIZE", "3200GB"))
temp_base <- get_env("TEMP_BASE", "/mnt/dev/nvme1n1p1/tmp_duckdb_dqd")

if (!nzchar(Sys.getenv("TEMP_DIR"))) {
  temp_dir <- file.path(temp_base, sprintf("dqd_%s_%s", stamp, Sys.getpid()))
  clean_temp_dir <- TRUE
} else {
  temp_dir <- Sys.getenv("TEMP_DIR")
  clean_temp_dir <- FALSE
}

keep_temp <- get_env("KEEP_TEMP", "0") == "1"
run_id <- get_env("RUN_ID", sprintf("dqd_%s_%s", stamp, Sys.getpid()))

json_file <- get_env("DQD_JSON_FILE", file.path(output_folder, sprintf("dqd_results_%s.json", run_id)))
csv_file <- get_env("DQD_CSV_FILE", file.path(output_folder, sprintf("dqd_results_%s.csv", run_id)))
extension_dir <- get_env("DUCKDB_EXTENSION_DIR", file.path(output_folder, "duckdb_extensions"))
dqd_output_file <- basename(json_file)
dqd_csv_file <- basename(csv_file)

cleanup <- function() {
  if (clean_temp_dir && !keep_temp && dir.exists(temp_dir)) {
    unlink(temp_dir, recursive = TRUE, force = TRUE)
  }
}
on.exit(cleanup(), add = TRUE)

for (path in c(output_folder, log_dir, temp_dir, extension_dir)) {
  dir.create(path, recursive = TRUE, showWarnings = FALSE)
}

if (!file.exists(db_file)) {
  stop("Database file not found: ", db_file)
}

Sys.setenv(DUCKDB_EXTENSION_DIRECTORY = extension_dir)
.libPaths(c("/usr/local/lib/R/site-library", .libPaths()))

suppressPackageStartupMessages({
  library(DatabaseConnector)
  library(DataQualityDashboard)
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

constant_getter <- function(value) {
  force(value)
  eval(substitute(function() VALUE, list(VALUE = value)), envir = baseenv())
}

connection_details <- DatabaseConnector::createConnectionDetails(
  dbms = "duckdb",
  server = db_file,
  extraSettings = list(
    config = list(
      threads = as.character(duckdb_threads),
      memory_limit = memory_limit,
      temp_directory = temp_dir,
      max_temp_directory_size = max_temp_size,
      preserve_insertion_order = "false"
    )
  )
)

connection_details$server <- constant_getter(normalizePath(db_file, mustWork = TRUE))

log_msg("db_file=", db_file)
log_msg("cdm_schema=", cdm_schema, " vocab_schema=", vocab_schema, " cohort_schema=", cohort_schema, " results_schema=", results_schema)
log_msg("dqd_threads=", dqd_threads, " duckdb_threads=", duckdb_threads, " memory_limit=", memory_limit, " temp_dir=", temp_dir)
log_msg("output_folder=", output_folder)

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
