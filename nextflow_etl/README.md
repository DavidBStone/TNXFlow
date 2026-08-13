# TriNetX Nextflow ETL

## Run commands from this directory in Bash:

cd /mnt/dev/sda1/ETL_scripts/nextflow_etl


## Step Names in order:

RAW_DEDUP
FORMAT_TRINETX
DUPLICATE_CHECK
DEDUPLICATION
BUILD_CDM
FINAL_OMOP_BUILD
OMOP_DQD


## Launch in plan mode first to report current state:

./bin/run_nextflow.sh --mode plan


## To accept a state change without running:

Manually mark selected step state as accepted/current without running ETL.

./bin/run_nextflow.sh \
  --mode accept \
  --steps <STEP_NAME> \
  --reason "<EXPLANATION HERE>"

This will update the state of step to "Done"   


## Run in execute mode to run stale ETL steps in order and update state:

./bin/run_nextflow.sh --mode execute

( 
If you only want to Run stale ETL steps up to a step, run as:

./bin/run_nextflow.sh \
  --mode execute \
  --until <LAST_STEP_TO_RUN>
)


