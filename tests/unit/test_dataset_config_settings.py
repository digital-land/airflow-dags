import boto3
import pytest
from moto import mock_aws

from dags.utils import (
    CONFIG_DATASET_KEY,
    SPECIFICATION_DATASET_KEY,
    is_published_to_datasette,
    load_specification_datasets,
)

BUCKET = "test-collection-data"


@pytest.mark.parametrize(
    "dataset, expected",
    [
        ({"dataset": "title-boundary", "datasette": "false"}, False),
        ({"dataset": "conservation-area", "datasette": ""}, True),
        ({"dataset": "title-boundary", "datasette": ""}, True),
        ({"dataset": "conservation-area", "datasette": "false"}, False),
    ],
)
def test_is_published_to_datasette_reads_config_column(dataset, expected):
    assert is_published_to_datasette(dataset) is expected


@pytest.mark.parametrize(
    "dataset, expected",
    [
        ({"dataset": "title-boundary"}, False),
        ({"dataset": "conservation-area"}, True),
    ],
)
def test_is_published_to_datasette_falls_back_without_column(dataset, expected):
    assert is_published_to_datasette(dataset) is expected


def _put(s3, key, text):
    s3.put_object(Bucket=BUCKET, Key=key, Body=text.encode("utf-8"))


def test_load_specification_datasets_copies_config_settings(mock_aws_credentials):
    with mock_aws():
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket=BUCKET)
        _put(
            s3,
            SPECIFICATION_DATASET_KEY,
            "dataset,collection\n"
            "title-boundary,title-boundary\n"
            "conservation-area,conservation-area\n"
            "brownfield-land,brownfield-land\n",
        )
        _put(
            s3,
            CONFIG_DATASET_KEY,
            "dataset,environment,datasette\r\n"
            "title-boundary,production,false\r\n"
            "conservation-area,production,\r\n",
        )

        datasets = load_specification_datasets(BUCKET)

    assert datasets["title-boundary"]["environment"] == "production"
    assert datasets["title-boundary"]["datasette"] == "false"
    assert datasets["conservation-area"]["datasette"] == ""
    assert datasets["brownfield-land"]["environment"] == ""
    assert "datasette" not in datasets["brownfield-land"]

    assert not is_published_to_datasette(datasets["title-boundary"])
    assert is_published_to_datasette(datasets["conservation-area"])
