import csv
import io
from datetime import date

import boto3
import pytest
from moto import mock_aws

from dags.provider_counts import (
    BUCKET,
    FIELDNAMES,
    OUTPUT_KEY,
    build_rows,
    dag,
    read_datasets,
    read_sources,
    to_csv,
)

DATASETS = [
    {"dataset": "tree", "environment": "production", "end-date": ""},
    {"dataset": "tree-preservation-order", "environment": "production", "end-date": ""},
    {"dataset": "brownfield-land", "environment": "production", "end-date": ""},
    {"dataset": "retired", "environment": "production", "end-date": "2025-02-01"},
    {"dataset": "only-in-dev", "environment": "development", "end-date": ""},
]


def source(organisation, pipelines, start, end="", endpoint="abc123"):
    return {
        "endpoint": endpoint,
        "organisation": organisation,
        "pipelines": pipelines,
        "entry-date": start,
        "end-date": end,
    }


def months(rows):
    return {row["month"]: row for row in rows}


def test_endpoint_ending_mid_month_does_not_count_for_that_month():
    sources = [source("local-authority:BRA", "tree", "2024-01-10", "2024-02-15")]

    rows = months(build_rows(DATASETS, sources, "production", date(2024, 3, 1)))

    assert rows["2024-01"]["providers"] == 1
    assert rows["2024-02"]["providers"] == 0
    assert rows["2024-03"]["providers"] == 0


def test_endpoint_with_no_end_date_counts_every_month_to_today():
    sources = [source("local-authority:BRA", "tree", "2024-01-10T09:00:00Z")]

    rows = build_rows(DATASETS, sources, "production", date(2024, 6, 15))

    assert [row["month"] for row in rows] == [
        "2024-01",
        "2024-02",
        "2024-03",
        "2024-04",
        "2024-05",
        "2024-06",
    ]
    assert all(row["providers"] == 1 for row in rows)


def test_endpoint_serving_two_datasets_is_one_provider_and_two_datasets():
    sources = [
        source("local-authority:BRA", "tree;tree-preservation-order", "2024-01-10")
    ]

    row = build_rows(DATASETS, sources, "production", date(2024, 1, 31))[-1]

    assert row["datasets"] == 2
    assert row["providers"] == 1


def test_providers_are_split_into_local_authorities_and_others():
    sources = [
        source("local-authority:BRA", "tree", "2024-01-01"),
        source("local-authority:HAS", "brownfield-land", "2024-01-01"),
        source("government-organisation:D1342", "tree", "2024-01-01"),
        source("national-park-authority:Q27159704", "tree", "2024-01-01"),
    ]

    row = build_rows(DATASETS, sources, "production", date(2024, 1, 31))[-1]

    assert row["providers"] == 4
    assert row["lpa_providers"] == 2
    assert row["other_providers"] == 2


def test_year_on_year_change_is_blank_until_a_year_earlier_exists():
    sources = [
        source("local-authority:BRA", "tree", "2023-01-05"),
        source("local-authority:HAS", "tree", "2023-06-01", "2023-09-01"),
        source("local-authority:SEV", "brownfield-land", "2024-01-20"),
        source("local-authority:CHT", "tree", "2024-01-20"),
    ]

    rows = months(build_rows(DATASETS, sources, "production", date(2024, 1, 31)))

    assert rows["2023-12"]["providers_year_before"] == ""
    assert rows["2023-12"]["providers_change"] == ""
    assert rows["2024-01"]["providers"] == 3
    assert rows["2024-01"]["providers_year_before"] == 1
    assert rows["2024-01"]["providers_change"] == 2
    assert rows["2024-01"]["datasets_year_before"] == 1
    assert rows["2024-01"]["datasets_change"] == 1


def test_rows_that_cannot_be_counted_are_ignored():
    sources = [
        source("local-authority:BRA", "tree", "2024-01-01"),
        source("local-authority:AAA", "tree", "2024-01-01", endpoint=""),  # no endpoint
        source("", "tree", "2024-01-01"),  # no organisation
        source("local-authority:BBB", "retired", "2024-01-01"),  # end-dated dataset
        source("local-authority:CCC", "only-in-dev", "2024-01-01"),  # not live here
    ]

    row = build_rows(DATASETS, sources, "production", date(2024, 1, 31))[-1]

    assert row["providers"] == 1
    assert row["datasets"] == 1


def test_development_counts_datasets_only_built_in_development():
    sources = [source("local-authority:CCC", "only-in-dev", "2024-01-01")]

    row = build_rows(DATASETS, sources, "development", date(2024, 1, 31))[-1]

    assert row["providers"] == 1


def test_fails_rather_than_writing_an_empty_file():
    with pytest.raises(ValueError):
        build_rows(DATASETS, [], "production", date(2024, 1, 31))


def test_rerunning_gives_the_same_file():
    sources = [
        source("local-authority:BRA", "tree;tree-preservation-order", "2022-03-01"),
        source("local-authority:HAS", "brownfield-land", "2023-07-07", "2024-05-01"),
    ]

    first = to_csv(build_rows(DATASETS, sources, "production", date(2024, 12, 15)))
    second = to_csv(build_rows(DATASETS, sources, "production", date(2024, 12, 15)))

    assert first == second
    assert first.splitlines()[0] == ",".join(FIELDNAMES)


def put_csv(s3, key, rows):
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=list(rows[0].keys()))
    writer.writeheader()
    writer.writerows(rows)
    s3.put_object(Bucket=BUCKET, Key=key, Body=buffer.getvalue().encode("utf-8"))


@mock_aws
def test_reads_inputs_from_s3_and_skips_collections_without_a_source_csv(
    mock_aws_credentials,
):
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket=BUCKET)
    put_csv(
        s3,
        "specification/dataset.csv",
        [
            {"dataset": "tree", "end-date": ""},
            {"dataset": "old", "end-date": "2020-01-01"},
        ],
    )
    put_csv(
        s3,
        "config/pipeline/dataset-config.csv",
        [{"dataset": "tree", "environment": "production"}],
    )
    put_csv(
        s3,
        "tree-preservation-order-collection/collection/source.csv",
        [{**source("local-authority:BRA", "tree", "2024-01-01"), "licence": "ogl3"}],
    )

    datasets = read_datasets(s3, BUCKET)
    sources = read_sources(s3, BUCKET, ["tree-preservation-order", "no-source-csv"])

    assert datasets == [
        {"dataset": "tree", "end-date": "", "environment": "production"},
        {"dataset": "old", "end-date": "2020-01-01", "environment": ""},
    ]
    assert sources == [source("local-authority:BRA", "tree", "2024-01-01")]


def test_dag_runs_extract_then_transform_then_load_monthly():
    assert dag.dag_id == "provider-counts"
    assert dag.schedule_interval == "0 6 1 * *"
    assert dag.catchup is False
    assert dag.get_task("transform").upstream_task_ids == {"extract"}
    assert dag.get_task("load").upstream_task_ids == {"transform"}


def test_load_writes_the_report_to_the_collection_data_bucket():
    assert BUCKET == "development-collection-data"
    assert OUTPUT_KEY == "reporting/provider-counts.csv"
