import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.providers.slack.notifications.slack import send_slack_notification
from github_actions import trigger_workflow
from utils import dag_default_args, get_config

config = get_config()
logger = logging.getLogger(__name__)

dag_doc = """
Starts config's retire-erroring-endpoints at 10:00 UTC on the first weekday; runs after the nightly collection;
stays clear of batch assign and the 23:00 pipeline (they share a concurrency group);
on a weekday so that evening's pipeline merges the retirements; commit=false gives a dry run.

Airflow only starts the workflow; the workflow raises its own Slack alert if it fails. Production only, as the
GitHub App credentials it uses are only in the production Secrets Manager.
"""


def is_first_weekday_of_month(data_interval_end, dag_run, **_):
    """True on the first weekday of the month (the 1st, or Monday the 2nd/3rd), and always for manual runs"""

    if dag_run.run_type == "manual":
        return True

    day = data_interval_end.date()
    return day.weekday() < 5 and (day.day == 1 or (day.weekday() == 0 and day.day <= 3))


def trigger_retire_erroring_endpoints(**kwargs):
    """
    Start config's retire-erroring-endpoints pipeline, and a Slack alert if any stage fails.
    """

    inputs = {} if kwargs["params"]["commit"] else {"commit": "false"}

    trigger_workflow(
        config["env"],
        repository="digital-land/config",
        workflow="retire-erroring-endpoints.yml",
        inputs=inputs,
    )


if config["env"] == "production":
    with DAG(
        dag_id="trigger-retire-erroring-endpoints",
        default_args=dag_default_args,
        doc_md=dag_doc,
        description="Start config's retire erroring endpoints at 10:00 UTC on the first weekday of each month",
        schedule="0 10 * * 1-5",
        start_date=datetime(2024, 1, 1),
        catchup=False,
        params={
            "commit": Param(
                default=True,
                type="boolean",
                description="Commit the retirements; set to false for a dry run",
            ),
        },
        is_paused_upon_creation=False,
        on_failure_callback=[
            send_slack_notification(
                text="The DAG {{ dag.dag_id }} failed",
                channel="#planning-data-alerts",
                username="Airflow",
            )
        ],
    ) as dag:

        check_first_weekday = ShortCircuitOperator(
            task_id="check-first-weekday-of-month",
            python_callable=is_first_weekday_of_month,
        )

        trigger = PythonOperator(
            task_id="trigger-retire-erroring-endpoints",
            python_callable=trigger_retire_erroring_endpoints,
            retries=2,
            retry_delay=timedelta(minutes=5),
            execution_timeout=timedelta(minutes=5),
        )

        check_first_weekday >> trigger
