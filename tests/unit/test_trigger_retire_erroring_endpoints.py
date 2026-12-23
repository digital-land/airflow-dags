import importlib
import sys
from datetime import datetime, timezone
from unittest.mock import Mock

import pytest

MODULE = "dags.trigger_retire_erroring_endpoints"


@pytest.fixture
def load_dag_module(monkeypatch):
    """Import the DAG file afresh with the given environment, as Airflow would parse it there."""

    def load(env):
        monkeypatch.setattr("utils.get_config", lambda path=None: {"env": env})
        sys.modules.pop(MODULE, None)
        return importlib.import_module(MODULE)

    yield load
    sys.modules.pop(MODULE, None)


def test_trigger_starts_the_workflow_without_inputs_when_committing(
    load_dag_module, monkeypatch
):
    module = load_dag_module("production")
    trigger_workflow = Mock()
    monkeypatch.setattr(module, "trigger_workflow", trigger_workflow)

    module.trigger_retire_erroring_endpoints(params={"commit": True})

    trigger_workflow.assert_called_once_with(
        "production",
        repository="digital-land/config",
        workflow="retire-erroring-endpoints.yml",
        inputs={},
    )


def test_trigger_sends_commit_false_as_a_string_for_a_dry_run(
    load_dag_module, monkeypatch
):
    module = load_dag_module("production")
    trigger_workflow = Mock()
    monkeypatch.setattr(module, "trigger_workflow", trigger_workflow)

    module.trigger_retire_erroring_endpoints(params={"commit": False})

    trigger_workflow.assert_called_once_with(
        "production",
        repository="digital-land/config",
        workflow="retire-erroring-endpoints.yml",
        inputs={"commit": "false"},
    )


@pytest.mark.parametrize(
    "day_man, expected_man",
    [
        (datetime(2026, 11, 9, 10, tzinfo=timezone.utc), True),  # A Monday but > 3
    ],
)
def test_is_first_weekday_of_month_on_a_manual_run(
    load_dag_module, day_man, expected_man
):
    module = load_dag_module("production")

    assert (
        module.is_first_weekday_of_month(
            data_interval_end=day_man, dag_run=Mock(run_type="manual")
        )
        is expected_man
    )


@pytest.mark.parametrize(
    "day, expected",
    [
        (datetime(2026, 12, 1, 10, tzinfo=timezone.utc), True),  # Tue the 1st
        (
            datetime(2026, 8, 3, 10, tzinfo=timezone.utc),
            True,
        ),  # Mon, 1st was a Saturday
        (
            datetime(2026, 11, 2, 10, tzinfo=timezone.utc),
            True,
        ),  # Mon, the 1st was a Sunday
        (
            datetime(2026, 12, 2, 10, tzinfo=timezone.utc),
            False,
        ),  # The 2nd, but the 1st was already a weekday
        (
            datetime(2026, 11, 3, 10, tzinfo=timezone.utc),
            False,
        ),  # Day <3. but not a Monday
        (datetime(2026, 11, 9, 10, tzinfo=timezone.utc), False),  # A Monday but > 3
        (datetime(2026, 8, 1, 10, tzinfo=timezone.utc), False),  # Weekend
    ],
)
def test_is_first_weekday_of_month_on_a_scheduled_run(load_dag_module, day, expected):
    module = load_dag_module("production")

    assert (
        module.is_first_weekday_of_month(
            data_interval_end=day, dag_run=Mock(run_type="scheduled")
        )
        is expected
    )


def test_dag_runs_at_10(load_dag_module):
    dag = load_dag_module("production").dag

    assert dag.schedule_interval == "0 10 * * 1-5"
    assert dag.catchup is False
    assert dag.params["commit"] is True
    assert dag.get_task("trigger-retire-erroring-endpoints").upstream_task_ids == {
        "check-first-weekday-of-month"
    }


@pytest.mark.parametrize("env", ["development", "staging"])
def test_dag_is_not_created_outside_production(load_dag_module, env):
    assert not hasattr(load_dag_module(env), "dag")
