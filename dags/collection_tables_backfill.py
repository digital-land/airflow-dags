"""
Writes source, endpoint, log, resource and old_resource for every collection to Delta,
creating the tables, plus an empty converted_resource table.

Triggered manually. Run once in each environment before that environment's first
nightly collection-tables-emr-job run.
"""

from datetime import timedelta

import boto3
from airflow import DAG
from airflow.operators.python import PythonOperator
from collection_config import (
    ASSEMBLE_WAITER_DELAY_SECONDS,
    assemble_waiter_max_attempts,
)
from emr_dags_utils import get_secrets
from emr_log_streaming import (
    EmrServerlessStartJobWithLogsOperator,
    emr_log_group,
    emr_monitoring_configuration,
)
from utils import PYSPARK_PYTHON_CONF, dag_default_args, get_config

config = get_config()
ENV = config["env"]
EXECUTION_ROLE_ARN = get_secrets("emr_execution_role", ENV)

S3_BUCKET = f"{ENV}-pd-batch-jobs-codepackage-bucket"
S3_LOG_BUCKET = f"{ENV}-pd-batch-jobs-logs-bucket"
BACKFILL_TIMEOUT = timedelta(hours=3)


def get_emr_application_id(**context):
    """Get EMR application ID and push to XCom."""
    app_name = f"{ENV}-pd-batch-emrsl-application"
    client = boto3.client("emr-serverless", region_name="eu-west-2")
    response = client.list_applications(maxResults=50)
    for app in response.get("applications", []):
        if app["name"] == app_name:
            app_id = app["id"]
            context["ti"].xcom_push(key="application_id", value=app_id)
            return app_id
    raise ValueError(f"EMR application '{app_name}' not found")


with DAG(
    "collection-tables-backfill",
    default_args=dag_default_args,
    description="Backfill the collection Delta tables for every collection",
    doc_md=__doc__,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
) as dag:

    get_app_id = PythonOperator(
        task_id="get-emr-app-id",
        python_callable=get_emr_application_id,
        execution_timeout=timedelta(minutes=2),
    )

    backfill_emr_task = EmrServerlessStartJobWithLogsOperator(
        task_id="collection-tables-backfill-emr-job",
        application_id='{{ task_instance.xcom_pull(task_ids="get-emr-app-id", key="application_id") }}',
        execution_role_arn=EXECUTION_ROLE_ARN,
        job_driver={
            "sparkSubmit": {
                "entryPoint": f"s3://{S3_BUCKET}/pkg/entry_script/run_collection_tables.py",
                "entryPointArguments": [
                    "--env",
                    ENV,
                    "--collection-data-path",
                    f"s3://{ENV}-collection-data/",
                    "--parquet-datasets-path",
                    f"s3://{ENV}-parquet-datasets",
                ],
                "sparkSubmitParameters": (
                    f"--py-files s3://{S3_BUCKET}/pkg/whl_pkg/pyspark_jobs-0.1.0-py3-none-any.whl "
                    f"{PYSPARK_PYTHON_CONF}"
                ),
            }
        },
        configuration_overrides=emr_monitoring_configuration(
            f"s3://{S3_LOG_BUCKET}/", emr_log_group(ENV)
        ),
        name="collection-tables-backfill-job",
        wait_for_completion=True,
        aws_conn_id="aws_default",
        waiter_max_attempts=assemble_waiter_max_attempts(BACKFILL_TIMEOUT),
        waiter_delay=ASSEMBLE_WAITER_DELAY_SECONDS,
        execution_timeout=BACKFILL_TIMEOUT,
    )

    get_app_id >> backfill_emr_task
