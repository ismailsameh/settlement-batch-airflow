"""The alert templates render with the context Airflow really passes to each callback."""

from __future__ import annotations

from types import SimpleNamespace

import jinja2
from airflow.api_fastapi.core_api.datamodels.dag_run import DAGRunResponse

from acme_settlement.orchestration import DEADLINE_HTML, DEADLINE_SUBJECT, FAILURE_HTML, FAILURE_SUBJECT


def render(template: str, **context: object) -> str:
    return jinja2.Environment(undefined=jinja2.StrictUndefined).from_string(template).render(**context)


def test_deadline_alert_uses_fields_of_the_dag_run_response_model() -> None:
    # Deadline callbacks receive DAGRunResponse.model_dump(mode="json"), so only its fields exist.
    assert {"dag_id", "dag_run_id", "data_interval_start"} <= set(DAGRunResponse.model_fields)
    dag_run = {
        "dag_id": "daily_settlement",
        "dag_run_id": "scheduled__2026-12-14T04:00:00+00:00",
        "data_interval_start": "2026-12-13T04:00:00Z",
    }
    deadline = {"deadline_time": "2026-12-14 08:00:00+00:00"}
    subject = render(DEADLINE_SUBJECT, dag_run=dag_run, deadline=deadline)
    body = render(DEADLINE_HTML, dag_run=dag_run, deadline=deadline)
    assert subject == "[Acme Payments] DEADLINE MISSED daily_settlement business date 2026-12-13"
    assert "scheduled__2026-12-14T04:00:00+00:00" in body
    assert "2026-12-14 08:00:00+00:00" in body


def test_failure_alert_gives_the_error_and_the_runbook_step() -> None:
    ti = SimpleNamespace(
        dag_id="daily_settlement",
        task_id="validate_files",
        run_id="scheduled__2026-12-16T04:00:00+00:00",
        try_number=1,
        max_tries=3,
        log_url="http://localhost:8080/log",
    )
    error = "QUASAR_20261215.dat: trailer says 366 records, file has 365"
    subject = render(FAILURE_SUBJECT, ti=ti)
    body = render(FAILURE_HTML, ti=ti, exception=error, error_type="DataQualityError")
    assert (
        subject
        == "[Acme Payments] FAILED daily_settlement.validate_files (scheduled__2026-12-16T04:00:00+00:00)"
    )
    assert f"DataQualityError: {error}" in body
    assert "Ask the scheme to\nresend a corrected file" in body
    watcher = render(
        FAILURE_HTML,
        ti=SimpleNamespace(**{**vars(ti), "task_id": "wait_for_nova"}),
        exception="Trigger timeout",
        error_type="AirflowSensorTimeout",
    )
    assert "did not arrive before the cut-off" in watcher
