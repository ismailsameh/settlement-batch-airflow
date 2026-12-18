"""DAG integrity: the DAG files import, form acyclic graphs and follow the house rules."""

from __future__ import annotations

import json
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from airflow.dag_processing.dagbag import DagBag
from airflow.providers.sftp.sensors.sftp import SFTPSensor
from airflow.sdk import CronDataIntervalTimetable, DeadlineReference, ExceptionRetryPolicy
from airflow.serialization.serialized_objects import DagSerialization

from acme_settlement.config import Settings
from acme_settlement.orchestration import DAILY_RECON, OWNER, FailureAlert

ROOT = Path(__file__).resolve().parents[2]
KNOWN_POOLS = set(json.loads((ROOT / "config" / "pools.json").read_text())) | {"default_pool"}
SCHEMES = Settings.from_env().schemes
DAG_IDS = ("daily_settlement", "weekly_report")


@pytest.fixture(scope="module")
def dagbag() -> DagBag:
    # known_pools makes the DagBag reject any task that uses a pool airflow-init does not create.
    return DagBag(dag_folder=ROOT / "dags", known_pools=KNOWN_POOLS)


@pytest.fixture(scope="module")
def dags(dagbag: DagBag) -> dict[str, Any]:
    """The parsed DAG objects (typed loosely: Airflow's DagBag types are a wide union)."""
    return dict(dagbag.dags)


def upstream_closure(dag: Any, task_id: str) -> set[str]:
    seen: set[str] = set()
    stack = [task_id]
    while stack:
        for parent in dag.get_task(stack.pop()).upstream_task_ids:
            if parent not in seen:
                seen.add(parent)
                stack.append(parent)
    return seen


def test_dag_files_import_without_errors(dagbag: DagBag) -> None:
    assert dagbag.import_errors == {}
    assert set(dagbag.dag_ids) == set(DAG_IDS)


@pytest.mark.parametrize("dag_id", DAG_IDS)
def test_graph_has_no_cycles(dags: dict[str, Any], dag_id: str) -> None:
    dag = dags[dag_id]
    # Kahn's algorithm: a topological order covering every task exists only for an acyclic graph.
    indegree = {t.task_id: len(t.upstream_task_ids) for t in dag.tasks}
    ready = [task_id for task_id, n in indegree.items() if n == 0]
    ordered = 0
    while ready:
        ordered += 1
        for child in dag.get_task(ready.pop()).downstream_task_ids:
            indegree[child] -= 1
            if indegree[child] == 0:
                ready.append(child)
    assert ordered == len(dag.tasks)


@pytest.mark.parametrize("dag_id", DAG_IDS)
def test_every_task_has_an_owner_retries_and_an_alert(dags: dict[str, Any], dag_id: str) -> None:
    for task in dags[dag_id].tasks:
        assert task.owner == OWNER, task.task_id
        assert task.retries >= 1, task.task_id
        assert task.retry_exponential_backoff == 2.0, task.task_id
        assert task.max_retry_delay is not None, task.task_id
        assert isinstance(task.retry_policy, ExceptionRetryPolicy), task.task_id
        callbacks = task.on_failure_callback
        callbacks = callbacks if isinstance(callbacks, list) else [callbacks]
        assert any(isinstance(cb, FailureAlert) for cb in callbacks), task.task_id


@pytest.mark.parametrize("dag_id", DAG_IDS)
def test_dag_serializes_like_the_scheduler_needs(dags: dict[str, Any], dag_id: str) -> None:
    serialized = DagSerialization.to_dict(dags[dag_id])
    restored = DagSerialization.from_dict(serialized)
    assert set(restored.task_ids) == set(dags[dag_id].task_ids)


def test_daily_settlement_runs_one_business_date_at_a_time(dags: dict[str, Any]) -> None:
    dag = dags["daily_settlement"]
    assert isinstance(dag.timetable, CronDataIntervalTimetable)
    assert dag.catchup is True
    assert dag.max_active_runs == 1
    assert dag.is_paused_upon_creation is False


def test_daily_settlement_has_a_deadline_alert(dags: dict[str, Any]) -> None:
    [alert] = dags["daily_settlement"].deadline
    assert alert.reference == DeadlineReference.DAGRUN_LOGICAL_DATE
    assert alert.interval == timedelta(days=1) + Settings.from_env().deadline_after_start


@pytest.mark.parametrize("scheme", SCHEMES)
def test_file_watchers_are_deferrable_and_time_out(dags: dict[str, Any], scheme: str) -> None:
    sensor = dags["daily_settlement"].get_task(f"wait_for_{scheme.lower()}")
    assert isinstance(sensor, SFTPSensor)
    assert sensor.deferrable is True
    assert sensor.timeout > 0
    assert sensor.execution_timeout is not None
    assert sensor.execution_timeout.total_seconds() > sensor.timeout


def test_validation_gates_every_lane_and_reconcile_waits_for_all(dags: dict[str, Any]) -> None:
    dag = dags["daily_settlement"]
    watchers = {f"wait_for_{s.lower()}" for s in SCHEMES}
    assert watchers <= dag.get_task("validate_files").upstream_task_ids
    for scheme in SCHEMES:
        for step in ("download", "parse", "load"):
            assert "validate_files" in upstream_closure(dag, f"{scheme.lower()}.{step}")
    assert {f"{s.lower()}.load" for s in SCHEMES} <= dag.get_task("reconcile").upstream_task_ids
    assert "reconcile" in upstream_closure(dag, "notify")


def test_quantitative_resources_use_pools(dags: dict[str, Any]) -> None:
    dag = dags["daily_settlement"]
    assert dag.get_task("validate_files").pool == "sftp_sessions"
    for scheme in SCHEMES:
        assert dag.get_task(f"{scheme.lower()}.download").pool == "sftp_sessions"
        assert dag.get_task(f"{scheme.lower()}.load").pool == "target_db"
    assert dag.get_task("reconcile").pool == "target_db"


def test_weekly_report_is_triggered_by_the_daily_asset(dags: dict[str, Any]) -> None:
    assert DAILY_RECON in dags["daily_settlement"].get_task("reconcile").outlets
    assert list(dags["weekly_report"].timetable.asset_condition.objects) == [DAILY_RECON]
