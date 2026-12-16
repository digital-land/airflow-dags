"""
Provider counts (config#2900).

Once a month, rebuild a time series of how many datasets and data providers the platform
has had, from every collection's source.csv, and publish it at
s3://<env>-collection-data/reporting/provider-counts.csv (/reporting/provider-counts.csv
on the files CDN). The Consumers team use it for the performance page (digital-land#747).
"""

import calendar
import csv
import io
import logging
from datetime import date, datetime, timedelta

import boto3
from airflow.decorators import dag, task
from airflow.providers.slack.notifications.slack import send_slack_notification
from botocore.exceptions import ClientError
from utils import (
    CONFIG_DATASET_KEY,
    SPECIFICATION_DATASET_KEY,
    dag_default_args,
    get_config,
    is_dataset_available,
)

config = get_config()
logger = logging.getLogger(__name__)

ENV = config["env"]
BUCKET = f"{ENV}-collection-data"
COLLECTION_KEY = "specification/collection.csv"
OUTPUT_KEY = "reporting/provider-counts.csv"

COUNTS = ["datasets", "providers", "lpa_providers", "other_providers"]
FIELDNAMES = (
    ["month"]
    + COUNTS
    + [f"{name}_year_before" for name in COUNTS]
    + [f"{name}_change" for name in COUNTS]
)

# The only source.csv columns the counts need.
SOURCE_COLUMNS = ["endpoint", "organisation", "pipelines", "entry-date", "end-date"]

DOC_MD = """
### Provider counts

Monthly time series of the number of datasets and data providers on the platform, for the
Consumers team's performance page (config#2900, digital-land#747).

**Output:** `s3://<env>-collection-data/reporting/provider-counts.csv`, published by the files
CDN at `/reporting/provider-counts.csv`. One row per month, from the first endpoint's
entry-date to the current month, overwritten on every run.

**Definitions** (the same rules as provision_quality in pyspark-jobs):

* A **provider** for a month is an organisation with at least one source.csv row that has an
  endpoint, an entry-date on or before the month end, and no end-date or one after it.
  `lpa_providers` are `local-authority:*`, `other_providers` are everyone else (including
  national sources).
* A **dataset** for a month is a dataset with at least one provider that month. Only datasets
  live in this environment (and not end-dated) are counted.
* `*_year_before` and `*_change` compare with the same month a year earlier, and are blank
  where there is no year earlier.

The whole series is recalculated on every run, so a rerun gives the same file.

**Tasks:** extract (read the specification and every source.csv from S3) >> transform
(count) >> load (write the CSV).
"""


# ------------------------------------------------------------------------------------
# Transform helpers: plain functions, no AWS, so they can be unit tested on small rows.
# ------------------------------------------------------------------------------------


def live_datasets(datasets, env):
    """Datasets built in `env` and not end-dated, as in provision_quality's live_datasets."""
    return {
        row["dataset"]
        for row in datasets
        if is_dataset_available(row, env) and not row.get("end-date")
    }


def endpoint_periods(sources, live):
    """
    One (dataset, organisation, start, end) per source row with an endpoint and an
    organisation, for each live dataset in its `pipelines`. Dates are cut to YYYY-MM-DD,
    and end is "" while the endpoint is still active.
    """
    periods = []
    for row in sources:
        organisation = row.get("organisation", "")
        start = (row.get("entry-date") or "")[:10]
        if not row.get("endpoint") or not organisation or not start:
            continue
        end = (row.get("end-date") or "")[:10]
        for dataset in (row.get("pipelines") or "").split(";"):
            if dataset in live:
                periods.append((dataset, organisation, start, end))
    return periods


def month_ends(first, last):
    """Every month-end date, as YYYY-MM-DD, from the month of `first` to the month of `last`."""
    year, month = first.year, first.month
    while (year, month) <= (last.year, last.month):
        yield date(year, month, calendar.monthrange(year, month)[1]).isoformat()
        year, month = (year + 1, 1) if month == 12 else (year, month + 1)


def is_active(start, end, month_end):
    """Started on or before the month end, and not ended by it."""
    return start <= month_end and (end == "" or end > month_end)


def counts_for_month(periods, month_end):
    active = [
        (d, o) for d, o, start, end in periods if is_active(start, end, month_end)
    ]
    providers = {organisation for _, organisation in active}
    lpas = {o for o in providers if o.startswith("local-authority:")}
    return {
        "datasets": len({dataset for dataset, _ in active}),
        "providers": len(providers),
        "lpa_providers": len(lpas),
        "other_providers": len(providers) - len(lpas),
    }


def build_rows(datasets, sources, env, today):
    """The provider-counts rows, one per month, with year-on-year comparison."""
    periods = endpoint_periods(sources, live_datasets(datasets, env))
    if not periods:
        raise ValueError("No active endpoints found for any live dataset")

    first = date.fromisoformat(min(start for _, _, start, _ in periods))
    by_month = {
        month_end[:7]: counts_for_month(periods, month_end)
        for month_end in month_ends(first, today)
    }

    rows = []
    for month, counts in by_month.items():
        year, mon = month.split("-")
        year_before = by_month.get(f"{int(year) - 1}-{mon}")
        row = {"month": month, **counts}
        for name in COUNTS:
            row[f"{name}_year_before"] = year_before[name] if year_before else ""
            row[f"{name}_change"] = (
                counts[name] - year_before[name] if year_before else ""
            )
        rows.append(row)
    return rows


def to_csv(rows):
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=FIELDNAMES, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return buffer.getvalue()


# ------------------------------------------------------------------------------------
# S3 helpers
# ------------------------------------------------------------------------------------


def read_csv(s3, bucket, key):
    response = s3.get_object(Bucket=bucket, Key=key)
    return list(csv.DictReader(io.StringIO(response["Body"].read().decode("utf-8"))))


def read_sources(s3, bucket, collections):
    """Every collection's source.csv rows, keeping only the columns the counts need."""
    sources = []
    for collection in collections:
        key = f"{collection}-collection/collection/source.csv"
        try:
            rows = read_csv(s3, bucket, key)
        except ClientError as error:
            if error.response["Error"]["Code"] in ("NoSuchKey", "404"):
                logger.warning(
                    "No source.csv for %s at s3://%s/%s", collection, bucket, key
                )
                continue
            raise
        sources += [
            {column: row.get(column, "") for column in SOURCE_COLUMNS} for row in rows
        ]
    return sources


def read_datasets(s3, bucket):
    """The specification's datasets, with each one's environment from dataset-config.csv."""
    environments = {
        row["dataset"]: row["environment"]
        for row in read_csv(s3, bucket, CONFIG_DATASET_KEY)
    }
    return [
        {
            "dataset": row["dataset"],
            "end-date": row.get("end-date", ""),
            "environment": environments.get(row["dataset"], ""),
        }
        for row in read_csv(s3, bucket, SPECIFICATION_DATASET_KEY)
    ]


# ------------------------------------------------------------------------------------
# DAG
# ------------------------------------------------------------------------------------

failure_callbacks = []
if ENV == "production":
    failure_callbacks.append(
        send_slack_notification(
            text="The DAG {{ dag.dag_id }} failed",
            channel="#planning-data-alerts",
            username="Airflow",
        )
    )


@dag(
    dag_id="provider-counts",
    description="Monthly counts of datasets and data providers, published to /reporting/provider-counts.csv",
    default_args={**dag_default_args, "dagrun_timeout": timedelta(minutes=30)},
    schedule="0 6 1 * *",  # 06:00 UTC on the 1st of every month - also triggerable manually
    start_date=datetime(2024, 1, 1),
    catchup=False,
    doc_md=DOC_MD,
    is_paused_upon_creation=False,
    on_failure_callback=failure_callbacks,
)
def provider_counts():
    @task
    def extract():
        s3 = boto3.client("s3")
        collections = [
            row["collection"] for row in read_csv(s3, BUCKET, COLLECTION_KEY)
        ]
        datasets = read_datasets(s3, BUCKET)
        sources = read_sources(s3, BUCKET, collections)
        logger.info(
            "Read %d datasets and %d source rows from %d collections",
            len(datasets),
            len(sources),
            len(collections),
        )
        return {"datasets": datasets, "sources": sources}

    @task
    def transform(extracted):
        rows = build_rows(
            extracted["datasets"], extracted["sources"], ENV, date.today()
        )
        latest = rows[-1]
        logger.info(
            "%d months from %s to %s. Latest: %d datasets, %d providers (%d LPAs, %d others)",
            len(rows),
            rows[0]["month"],
            latest["month"],
            latest["datasets"],
            latest["providers"],
            latest["lpa_providers"],
            latest["other_providers"],
        )
        return to_csv(rows)

    @task
    def load(content):
        boto3.client("s3").put_object(
            Bucket=BUCKET,
            Key=OUTPUT_KEY,
            Body=content.encode("utf-8"),
            ContentType="text/csv",
        )
        logger.info("Wrote s3://%s/%s", BUCKET, OUTPUT_KEY)

    load(transform(extract()))


dag = provider_counts()
