import logging
from airflow.operators.bash import BashOperator

logger = logging.getLogger(__name__)

SODA_PATH = "/opt/airflow/include/soda"
DATASOURCE = "pg_datasource"

def yt_elt_data_quality(schema):
    # checks.yml runs on every schema; checks_core.yml only on core,
    # because staging has no Video_Type and keeps Duration as text.
    check_files = f"{SODA_PATH}/checks.yml"
    if schema == "core":
        check_files += f" {SODA_PATH}/checks_core.yml"
    try:
        task = BashOperator(
            task_id=f"soda_test_{schema}",
            bash_command=f"soda scan -d {DATASOURCE} -c {SODA_PATH}/configuration.yml -v SCHEMA={schema} {check_files}",
            # Scanning the same bad data again gives the same result, so fail at once.
            retries=0,
        )
        return task
    except Exception as e:
        logger.error(f"Error running data quality check for schema: {schema}")
        raise e