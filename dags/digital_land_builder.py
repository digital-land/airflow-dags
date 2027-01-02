import logging
import time
import uuid
from datetime import timedelta

import boto3
from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator
from airflow.providers.slack.notifications.slack import send_slack_notification
from botocore.exceptions import BotoCoreError, ClientError
from emr_dags_utils import get_secrets
from emr_log_streaming import (
    EmrServerlessStartJobWithLogsOperator,
    emr_log_group,
    emr_monitoring_configuration,
)
from github_actions import trigger_workflow
from utils import (
    PYSPARK_PYTHON_CONF,
    dag_default_args,
    get_config,
    push_log_variables,
    push_vpc_config,
)

config = get_config()
logger = logging.getLogger(__name__)
ecs_cluster = f"{config['env']}-cluster"
# digital-land-builder task definition name
digital_land_builder_task_name = f"{config['env']}-mwaa-digital-land-builder-task"
sqlite_injection_task_name = f"{config['env']}-sqlite-ingestion-task"
sqlite_injection_task_container_name = f"{config['env']}-sqlite-ingestion"

# reporting-task-definition name
reporting_task_name = f"{config['env']}-reporting-task"
reporting_task_container_name = f"{config['env']}-reporting"


failure_callbacks = []
if config["env"] == "production":
    failure_callbacks.append(
        send_slack_notification(
            text="The DAG {{ dag.dag_id }} failed",
            channel="#planning-data-alerts",
            username="Airflow",
        )
    )

dag_doc = """
Builds `digital-land.sqlite3` from every collection's outputs, uploads it to S3 and loads it into Postgres,
and runs the assemble-tasks and provision-quality EMR jobs.

Once Datasette has had time to reload the new data (production waits an hour), the CloudFront caches
for Datasette and the front ends are cleared, the job waits for those invalidations to complete, and then
clears them all again. The front ends read Datasette through its CDN, so they can re-cache old Datasette
answers until Datasette's own cache is clear; the second pass removes anything cached that way.
Production then runs the reporting task and, on weekdays, starts config's `batch-assign.yml` workflow,
which reads the issue data this job has just rebuilt. Airflow only starts that workflow; the workflow
raises its own Slack alert if it fails.

When assemble-tasks succeeds, `invalidate-task-cache` clears `/task.json*` on the www CloudFront
distribution (`www_cloudfront_distribution_id` in config.json), so LPA task lists show the new tasks straight away.
"""


with DAG(
    dag_id="build-digital-land-builder",
    default_args=dag_default_args,
    doc_md=dag_doc,
    description="Run digital-land-builder and upload files to S3",
    schedule=None,
    catchup=False,
    params={
        "cpu": Param(default=8192, type="integer"),
        "memory": Param(default=32768, type="integer"),
        "debug": Param(default=False, type="boolean"),
    },
    render_template_as_native_obj=True,
    is_paused_upon_creation=False,
    on_failure_callback=failure_callbacks,
) as dag:

    def invalidate_cloudfront_cache(**kwargs):
        """
        Clear every configured CloudFront distribution, wait for those invalidations to complete,
        then clear them all again. The front ends read Datasette through its CDN, so one can
        re-cache an old Datasette answer before Datasette's own invalidation completes; the
        second pass clears anything cached that way.
        """
        distribution_ids = kwargs["conf"].get(
            section="custom",
            key="digital_land_cloudfront_distribution_ids",
            fallback="",
        )
        distribution_ids = [
            distribution_id.strip()
            for distribution_id in distribution_ids.split(",")
            if distribution_id.strip()
        ]

        if not distribution_ids:
            logger.info(
                "No CloudFront distribution IDs found for environment %s. Skipping cache invalidation.",
                config["env"],
            )
            raise AirflowSkipException(
                "No digital_land_cloudfront_distribution_ids configured"
            )

        paths = ["/*"]
        cloudfront = boto3.client("cloudfront")

        def invalidate_all():
            invalidation_ids = {}
            for distribution_id in distribution_ids:
                try:
                    invalidation = cloudfront.create_invalidation(
                        DistributionId=distribution_id,
                        InvalidationBatch={
                            "Paths": {
                                "Quantity": len(paths),
                                "Items": paths,
                            },
                            "CallerReference": f"{kwargs['dag_run'].run_id}-{distribution_id}-{uuid.uuid4()}",
                        },
                    )
                    invalidation_ids[distribution_id] = invalidation["Invalidation"][
                        "Id"
                    ]
                except (BotoCoreError, ClientError):
                    logger.exception(
                        "CloudFront cache invalidation failed for distribution %s",
                        distribution_id,
                    )
            return invalidation_ids

        logger.info(
            "Invalidating CloudFront cache for distributions %s with paths %s",
            distribution_ids,
            paths,
        )
        for distribution_id, invalidation_id in invalidate_all().items():
            try:
                cloudfront.get_waiter("invalidation_completed").wait(
                    DistributionId=distribution_id, Id=invalidation_id
                )
            except (BotoCoreError, ClientError):
                logger.exception(
                    "Waiting for CloudFront invalidation %s on distribution %s failed",
                    invalidation_id,
                    distribution_id,
                )

        logger.info(
            "Invalidating CloudFront cache again for distributions %s with paths %s",
            distribution_ids,
            paths,
        )
        invalidate_all()

    def invalidate_task_cache(**kwargs):
        """
        Clear /task.json on the www CloudFront distribution once assemble-tasks has written the
        new task table, then wait for the invalidation to complete. Only /task.json* is cleared
        (every query-string version of it), not the whole site.
        """
        distribution_id = (config.get("www_cloudfront_distribution_id") or "").strip()

        if not distribution_id:
            logger.info(
                "No www CloudFront distribution ID found for environment %s. Skipping task cache invalidation.",
                config["env"],
            )
            raise AirflowSkipException(
                "No www_cloudfront_distribution_id in config.json"
            )

        paths = ["/task.json*"]
        cloudfront = boto3.client("cloudfront")

        logger.info(
            "Invalidating CloudFront cache for distribution %s with paths %s",
            distribution_id,
            paths,
        )
        try:
            invalidation = cloudfront.create_invalidation(
                DistributionId=distribution_id,
                InvalidationBatch={
                    "Paths": {"Quantity": len(paths), "Items": paths},
                    "CallerReference": f"{kwargs['dag_run'].run_id}-{distribution_id}-{uuid.uuid4()}",
                },
            )
            invalidation_id = invalidation["Invalidation"]["Id"]
            cloudfront.get_waiter("invalidation_completed").wait(
                DistributionId=distribution_id, Id=invalidation_id
            )
            logger.info(
                "CloudFront invalidation %s on distribution %s completed",
                invalidation_id,
                distribution_id,
            )
        except (BotoCoreError, ClientError):
            logger.exception(
                "CloudFront task cache invalidation failed for distribution %s",
                distribution_id,
            )

    def trigger_batch_assign(**kwargs):
        """
        Start config's batch-assign workflow for every scope. It reads the issue data this DAG has just
        rebuilt through Datasette's CDN, so it runs once the caches are cleared. Weekdays only, because
        its commits wait on config-manager-update until the evening pipeline merges them, Mon-Fri.
        """
        if kwargs["logical_date"].weekday() >= 5:
            raise AirflowSkipException("Batch assign only runs on weekdays")

        trigger_workflow(
            config["env"],
            repository="digital-land/config",
            workflow="batch-assign.yml",
            inputs={"scope": "all"},
        )

    def configure_dag(**kwargs):
        """
        function which returns the relevant configuration details
        and stores them in xcoms for other tasks. this includes:
        - get and process params into correct formats
        - read in env variables
        - access options defined in the task definitions
        """

        ti = kwargs["ti"]

        # add env from config
        ti.xcom_push(key="env", value=config["env"])

        # add DAG parameters
        params = kwargs["params"]

        memory = int(params.get("memory"))
        cpu = int(params.get("cpu"))
        transformed_jobs = str(kwargs["params"].get("transformed-jobs"))
        dataset_jobs = str(kwargs["params"].get("dataset-jobs"))
        incremental_loading_override = bool(
            kwargs["params"].get("incremental-loading-override")
        )
        regenerate_log_override = bool(kwargs["params"].get("regenerate-log-override"))
        debug = bool(params.get("debug", False))

        # Push values to XCom
        ti.xcom_push(key="memory", value=memory)
        ti.xcom_push(key="cpu", value=cpu)
        ti.xcom_push(key="transformed-jobs", value=transformed_jobs)
        ti.xcom_push(key="dataset-jobs", value=dataset_jobs)
        ti.xcom_push(
            key="incremental-loading-override", value=incremental_loading_override
        )
        ti.xcom_push(key="regenerate-log-override", value=regenerate_log_override)

        collection_dataset_bucket_name = kwargs["conf"].get(
            section="custom", key="collection_dataset_bucket_name"
        )
        ti.xcom_push(
            key="collection-dataset-bucket-name", value=collection_dataset_bucket_name
        )

        # build entry point arguments for assemble-tasks EMR job
        tasks_args = [
            "--env",
            config["env"],
            "--collection-data-path",
            S3_DATA_PATH,
            "--entity-data-path",
            f"s3://{collection_dataset_bucket_name}/dataset/",
            "--parquet-datasets-path",
            f"s3://{config['env']}-parquet-datasets",
        ]
        if debug:
            tasks_args.append("--debug")
        ti.xcom_push(key="tasks-entry-point-args", value=tasks_args)

        # build entry point arguments for assemble-provision-quality EMR job
        provision_quality_args = [
            "--env",
            config["env"],
            "--collection-data-path",
            S3_DATA_PATH,
            "--entity-data-path",
            f"s3://{collection_dataset_bucket_name}/dataset/",
            "--parquet-datasets-path",
            f"s3://{config['env']}-parquet-datasets",
        ]
        if debug:
            provision_quality_args.append("--debug")
        ti.xcom_push(
            key="provision-quality-entry-point-args", value=provision_quality_args
        )

        # build entry point arguments for collection-tables EMR job
        collection_tables_args = [
            "--env",
            config["env"],
            "--collection-data-path",
            S3_DATA_PATH,
            "--parquet-datasets-path",
            f"s3://{config['env']}-parquet-datasets",
        ]
        ti.xcom_push(
            key="collection-tables-entry-point-args", value=collection_tables_args
        )

        # build entry point arguments for reporting-tables EMR job
        reporting_tables_args = [
            "--env",
            config["env"],
            "--parquet-datasets-path",
            f"s3://{config['env']}-parquet-datasets",
        ]
        ti.xcom_push(
            key="reporting-tables-entry-point-args", value=reporting_tables_args
        )

        # push collection-task log variables
        push_log_variables(
            ti,
            task_definition_name=digital_land_builder_task_name,
            container_name=digital_land_builder_task_name,
            prefix="collection-task",
        )

        # push  sqlite_ingestion log variables
        push_log_variables(
            ti,
            task_definition_name=sqlite_injection_task_name,
            container_name=sqlite_injection_task_container_name,
            prefix="sqlite-ingestion-task",
        )

        # push  sqlite_ingestion log variables
        push_log_variables(
            ti,
            task_definition_name=reporting_task_name,
            container_name=reporting_task_container_name,
            prefix="reporting-task",
        )

        # push aws vpc config
        push_vpc_config(ti, kwargs["conf"])

    configure_dag_task = PythonOperator(
        task_id="configure-dag",
        python_callable=configure_dag,
        dag=dag,
    )

    build_digital_land_builder = EcsRunTaskOperator(
        task_id="build-digital-land-builder",
        dag=dag,
        execution_timeout=timedelta(minutes=1800),
        cluster=ecs_cluster,
        task_definition=digital_land_builder_task_name,
        launch_type="FARGATE",
        overrides={
            "containerOverrides": [
                {
                    "name": digital_land_builder_task_name,
                    "environment": [
                        {"name": "ENVIRONMENT", "value": config["env"]},
                        {
                            "name": "COLLECTION_DATASET_BUCKET_NAME",
                            "value": '\'{{ task_instance.xcom_pull(task_ids="configure-dag", key="collection-dataset-bucket-name") | string }}\'',
                        },
                    ],
                }
            ]
        },
        network_configuration={
            "awsvpcConfiguration": '{{ task_instance.xcom_pull(task_ids="configure-dag", key="aws_vpc_config") }}'
        },
        awslogs_group='{{ task_instance.xcom_pull(task_ids="configure-dag", key="collection-task-log-group") }}',
        awslogs_region='{{ task_instance.xcom_pull(task_ids="configure-dag", key="collection-task-log-region") }}',
        awslogs_stream_prefix='{{ task_instance.xcom_pull(task_ids="configure-dag", key="collection-task-log-stream-prefix") }}',
        awslogs_fetch_interval=timedelta(seconds=1),
    )
    configure_dag_task >> build_digital_land_builder

    trigger_configuration_dag = TriggerDagRunOperator(
        task_id="trigger-configuration-dag",
        trigger_dag_id="configuration",
        wait_for_completion=True,
    )
    configure_dag_task >> trigger_configuration_dag

    invalidate_cloudfront_cache_task = PythonOperator(
        task_id="invalidate-cloudfront-cache",
        python_callable=invalidate_cloudfront_cache,
        execution_timeout=timedelta(minutes=60),
        dag=dag,
    )

    if config["env"] == "production":

        # datasette reloads digital-land.sqlite3 from S3->EFS roughly 13 minutes after the
        # builder finishes, and is unavailable for ~15 minutes while it reattaches - 404s
        # while the database is detached. This hour wait is to give a large buffer to
        # ensure the cache invalidations and reporting pick up todays data.
        def delay_execution(**kwargs):
            time.sleep(3600)  # (1 hour)

        wait_for_datasette_reload = PythonOperator(
            task_id="wait-for-datasette-reload",
            python_callable=delay_execution,
            execution_timeout=timedelta(minutes=70),
            dag=dag,
        )

        # reporting reads Datasette through its CDN, so runs once the caches are cleared
        run_reporting_task = EcsRunTaskOperator(
            task_id="run-reporting-task",
            dag=dag,
            execution_timeout=timedelta(minutes=1800),
            cluster=ecs_cluster,
            task_definition=reporting_task_name,
            launch_type="FARGATE",
            overrides={
                "containerOverrides": [
                    {
                        "name": f"{reporting_task_container_name}",
                        "environment": [
                            {
                                "name": "ENVIRONMENT",
                                "value": '\'{{ task_instance.xcom_pull(task_ids="configure-dag", key="env") | string }}\'',
                            },
                            {
                                "name": "COLLECTION_DATA_BUCKET",
                                "value": '{{ task_instance.xcom_pull(task_ids="configure-dag", key="collection-dataset-bucket-name") | string }}',
                            },
                        ],
                    },
                ]
            },
            network_configuration={
                "awsvpcConfiguration": '{{ task_instance.xcom_pull(task_ids="configure-dag", key="aws_vpc_config") }}'
            },
            awslogs_group='{{ task_instance.xcom_pull(task_ids="configure-dag", key="reporting-task-log-group") }}',
            awslogs_region='{{ task_instance.xcom_pull(task_ids="configure-dag", key="reporting-task-log-region") }}',
            awslogs_stream_prefix='{{ task_instance.xcom_pull(task_ids="configure-dag", key="reporting-task-log-stream-prefix") }}',
            awslogs_fetch_interval=timedelta(seconds=1),
        )

        trigger_batch_assign_task = PythonOperator(
            task_id="trigger-batch-assign",
            python_callable=trigger_batch_assign,
            execution_timeout=timedelta(minutes=5),
            dag=dag,
        )

        (
            build_digital_land_builder
            >> wait_for_datasette_reload
            >> invalidate_cloudfront_cache_task
            >> run_reporting_task
        )
        invalidate_cloudfront_cache_task >> trigger_batch_assign_task
    else:
        build_digital_land_builder >> invalidate_cloudfront_cache_task

    # now we want to load the digital land db into postgres using the sqlite innjection task
    postgres_loader_task = EcsRunTaskOperator(
        task_id="digital-land-postgres-loader",
        dag=dag,
        execution_timeout=timedelta(minutes=1800),
        cluster=ecs_cluster,
        task_definition=sqlite_injection_task_name,
        launch_type="FARGATE",
        overrides={
            "containerOverrides": [
                {
                    "name": f"{sqlite_injection_task_container_name}",
                    "environment": [
                        {
                            "name": "ENVIRONMENT",
                            "value": '\'{{ task_instance.xcom_pull(task_ids="configure-dag", key="env") | string }}\'',
                        },
                        {
                            "name": "S3_OBJECT_ARN",
                            "value": '\'arn:aws:s3:::{{ task_instance.xcom_pull(task_ids="configure-dag", key="collection-dataset-bucket-name") | string }}/digital-land-builder/dataset/digital-land.sqlite3\'',  # noqa E501
                        },
                    ],
                },
            ]
        },
        network_configuration={
            "awsvpcConfiguration": '{{ task_instance.xcom_pull(task_ids="configure-dag", key="aws_vpc_config") }}'
        },
        awslogs_group='{{ task_instance.xcom_pull(task_ids="configure-dag", key="sqlite-ingestion-task-log-group") }}',
        awslogs_region='{{ task_instance.xcom_pull(task_ids="configure-dag", key="sqlite-ingestion-task-log-region") }}',
        awslogs_stream_prefix='{{ task_instance.xcom_pull(task_ids="configure-dag", key="sqlite-ingestion-task-log-stream-prefix") }}',
        awslogs_fetch_interval=timedelta(seconds=1),
    )

    build_digital_land_builder >> postgres_loader_task

    ENV = config["env"]
    EXECUTION_ROLE_ARN = get_secrets("emr_execution_role", ENV)
    S3_BUCKET = f"{ENV}-pd-batch-jobs-codepackage-bucket"
    S3_LOG_BUCKET = f"{ENV}-pd-batch-jobs-logs-bucket"
    S3_TASKS_ENTRY_POINT = f"s3://{S3_BUCKET}/pkg/entry_script/run_tasks.py"
    S3_PROVISION_QUALITY_ENTRY_POINT = (
        f"s3://{S3_BUCKET}/pkg/entry_script/run_provision_quality.py"
    )
    S3_WHEEL_FILE = f"s3://{S3_BUCKET}/pkg/whl_pkg/pyspark_jobs-0.1.0-py3-none-any.whl"
    S3_LOG_URI = f"s3://{S3_LOG_BUCKET}/"
    S3_DATA_PATH = f"s3://{ENV}-collection-data/"
    S3_COLLECTION_TABLES_ENTRY_POINT = (
        f"s3://{S3_BUCKET}/pkg/entry_script/run_collection_tables.py"
    )
    S3_REPORTING_TABLES_ENTRY_POINT = (
        f"s3://{S3_BUCKET}/pkg/entry_script/run_reporting_tables.py"
    )

    def get_emr_application_id(**context):
        env = context["ti"].xcom_pull(task_ids="configure-dag", key="env")
        app_name = f"{env}-pd-batch-emrsl-application"
        client = boto3.client("emr-serverless", region_name="eu-west-2")
        response = client.list_applications(maxResults=50)
        for app in response.get("applications", []):
            if app["name"] == app_name:
                app_id = app["id"]
                context["ti"].xcom_push(key="application_id", value=app_id)
                return app_id
        raise ValueError(f"EMR application '{app_name}' not found")

    get_emr_app_id = PythonOperator(
        task_id="get-emr-app-id",
        python_callable=get_emr_application_id,
        execution_timeout=timedelta(minutes=2),
        dag=dag,
    )

    collection_tables_emr_task = EmrServerlessStartJobWithLogsOperator(
        task_id="build-collection-delta-tables",
        application_id='{{ task_instance.xcom_pull(task_ids="get-emr-app-id", key="application_id") }}',
        execution_role_arn=EXECUTION_ROLE_ARN,
        job_driver={
            "sparkSubmit": {
                "entryPoint": S3_COLLECTION_TABLES_ENTRY_POINT,
                "entryPointArguments": '{{ task_instance.xcom_pull(task_ids="configure-dag", key="collection-tables-entry-point-args") }}',
                "sparkSubmitParameters": f"--py-files {S3_WHEEL_FILE} {PYSPARK_PYTHON_CONF}",
            }
        },
        configuration_overrides=emr_monitoring_configuration(
            S3_LOG_URI, emr_log_group(ENV)
        ),
        name="build-collection-delta-tables-job",
        wait_for_completion=True,
        aws_conn_id="aws_default",
        waiter_max_attempts=180,
        waiter_delay=60,
        execution_timeout=timedelta(hours=3),
    )

    reporting_tables_emr_task = EmrServerlessStartJobWithLogsOperator(
        task_id="build-reporting-delta-tables",
        application_id='{{ task_instance.xcom_pull(task_ids="get-emr-app-id", key="application_id") }}',
        execution_role_arn=EXECUTION_ROLE_ARN,
        job_driver={
            "sparkSubmit": {
                "entryPoint": S3_REPORTING_TABLES_ENTRY_POINT,
                "entryPointArguments": '{{ task_instance.xcom_pull(task_ids="configure-dag", key="reporting-tables-entry-point-args") }}',
                "sparkSubmitParameters": f"--py-files {S3_WHEEL_FILE} {PYSPARK_PYTHON_CONF}",
            }
        },
        configuration_overrides=emr_monitoring_configuration(
            S3_LOG_URI, emr_log_group(ENV)
        ),
        name="build-reporting-delta-tables-job",
        wait_for_completion=True,
        aws_conn_id="aws_default",
        waiter_max_attempts=180,
        waiter_delay=60,
        execution_timeout=timedelta(hours=3),
    )

    assemble_tasks_emr_task = EmrServerlessStartJobWithLogsOperator(
        task_id="assemble-tasks",
        application_id='{{ task_instance.xcom_pull(task_ids="get-emr-app-id", key="application_id") }}',
        execution_role_arn=EXECUTION_ROLE_ARN,
        job_driver={
            "sparkSubmit": {
                "entryPoint": S3_TASKS_ENTRY_POINT,
                "entryPointArguments": '{{ task_instance.xcom_pull(task_ids="configure-dag", key="tasks-entry-point-args") }}',
                "sparkSubmitParameters": f"--py-files {S3_WHEEL_FILE} {PYSPARK_PYTHON_CONF} "
                "--conf spark.serializer=org.apache.spark.serializer.KryoSerializer",
            }
        },
        configuration_overrides=emr_monitoring_configuration(
            S3_LOG_URI, emr_log_group(ENV)
        ),
        name="assemble-tasks-job",
        wait_for_completion=True,
        aws_conn_id="aws_default",
        waiter_max_attempts=180,
        waiter_delay=60,
        execution_timeout=timedelta(hours=3),
    )

    assemble_provision_quality_emr_task = EmrServerlessStartJobWithLogsOperator(
        task_id="assemble-provision-quality",
        application_id='{{ task_instance.xcom_pull(task_ids="get-emr-app-id", key="application_id") }}',
        execution_role_arn=EXECUTION_ROLE_ARN,
        job_driver={
            "sparkSubmit": {
                "entryPoint": S3_PROVISION_QUALITY_ENTRY_POINT,
                "entryPointArguments": '{{ task_instance.xcom_pull(task_ids="configure-dag", key="provision-quality-entry-point-args") }}',
                "sparkSubmitParameters": f"--py-files {S3_WHEEL_FILE} {PYSPARK_PYTHON_CONF} "
                "--conf spark.serializer=org.apache.spark.serializer.KryoSerializer "
                "--conf spark.sql.maxPlanStringLength=8192",
            }
        },
        configuration_overrides=emr_monitoring_configuration(
            S3_LOG_URI, emr_log_group(ENV)
        ),
        name="assemble-provision-quality-job",
        wait_for_completion=True,
        aws_conn_id="aws_default",
        waiter_max_attempts=180,
        waiter_delay=60,
        execution_timeout=timedelta(hours=3),
    )

    invalidate_task_cache_task = PythonOperator(
        task_id="invalidate-task-cache",
        python_callable=invalidate_task_cache,
        execution_timeout=timedelta(minutes=30),
        dag=dag,
    )

    get_emr_app_id >> reporting_tables_emr_task
    trigger_configuration_dag >> reporting_tables_emr_task

    (
        configure_dag_task
        >> get_emr_app_id
        >> collection_tables_emr_task
        >> assemble_tasks_emr_task
        >> assemble_provision_quality_emr_task
    )
    assemble_tasks_emr_task >> invalidate_task_cache_task

    if config["env"] == "production":
        (assemble_provision_quality_emr_task >> run_reporting_task)
