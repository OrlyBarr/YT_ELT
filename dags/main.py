# YouTube ELT pipeline: produce_json -> update_db -> data_quality (-> build_dashboard)
from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
import pendulum
from datetime import datetime, timedelta
from api.video_stats import get_playlist_id, get_video_ids, extract_video_data, save_to_json
from datawarehouse.dwh import staging_table, core_table
from dataquality.soda import yt_elt_data_quality
from dashboard.build_dashboard import build_dashboard_task

# Define the local timezone
local_tz = pendulum.timezone("Asia/Jerusalem")

# Task settings: Airflow passes these to every task.
# DAG-level settings do not work here (Airflow ignores them); they go in dag_settings.
default_args ={
    "owner": "dataengineers",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "email": "data@engineers.com",
    # Retry temporary errors, waiting longer before each new try
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "start_date": datetime(2025, 1, 1, tzinfo=local_tz),
    # 'end_date': datetime(2030, 12, 31, tzinfo=local_tz),
}

# DAG settings: unpacked into every DAG(...) below.
dag_settings = {
    "max_active_runs": 1,                  # a second run waits for the first to finish
    "dagrun_timeout": timedelta(hours=1),  # a stuck run is failed after an hour
    "catchup": False,
}

# Variables
staging_schema = "staging"
core_schema = "core"

with DAG(
    dag_id= 'produce_json',
    default_args=default_args,
    description= 'DAG to produce JSON file with raw data',
    schedule='0 14 * * *',
    **dag_settings
) as dag_produce:

    # Define tasks
    playlist_id = get_playlist_id()
    video_ids = get_video_ids(playlist_id)
    extract_data = extract_video_data(video_ids)
    save_to_json_task = save_to_json(extract_data)
    
    trigger_update_db = TriggerDagRunOperator(
        task_id='trigger_update_db',
        trigger_dag_id='update_db',
    )

    # Define dependencies
    playlist_id >> video_ids >> extract_data >> save_to_json_task >> trigger_update_db


with DAG(
    dag_id= 'update_db',
    default_args=default_args,
    description= 'DAG to process JSON file and insert data into both staging and core schemas',
    schedule=None,
    **dag_settings
) as dag_update:

    # Define tasks
    update_staging = staging_table()
    update_core = core_table()
    trigger_data_quality = TriggerDagRunOperator(
        task_id='trigger_data_quality',
        trigger_dag_id='data_quality',
    )

    # Define dependencies
    update_staging >> update_core >> trigger_data_quality


with DAG(
    dag_id= 'data_quality',
    default_args=default_args,
    description= 'DAG to check the data quality on both layers in the db',
    schedule=None,
    **dag_settings
) as dag_quality:

    # Define tasks
    soda_validate_staging = yt_elt_data_quality(staging_schema)
    soda_validate_core = yt_elt_data_quality(core_schema)
    # Rebuild the HTML dashboard only after the core layer passes its checks
    refresh_dashboard = build_dashboard_task()


    # Define dependencies
    soda_validate_staging >> soda_validate_core >> refresh_dashboard

    
