"""Airflow glue shared by the two DAG files: defaults, alerts, deadline, asset, connections.

The settlement logic lives in the other modules of this package (no Airflow imports there). This
module adapts it to Airflow 3 concepts, so the DAG files stay short and read like a runbook.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date, datetime, timedelta
from typing import Any, cast

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.smtp.notifications.smtp import SmtpNotifier
from airflow.sdk import (
    Asset,
    AsyncCallback,
    Context,
    DeadlineAlert,
    DeadlineReference,
    ExceptionRetryPolicy,
    RetryAction,
    RetryRule,
)

from acme_settlement.config import Settings
from acme_settlement.db import Connection
from acme_settlement.errors import DataQualityError

OWNER = "settlement-ops"

# Out-condition of daily_settlement and in-condition of weekly_report (Control-M "conditions").
# The URI names the table it stands for: database "settlement", schema "settlement", table recon_summary.
DAILY_RECON = Asset(
    name="acme_daily_recon",
    uri="postgres://target-db:5432/settlement/settlement/recon_summary",
)

# Bad data never fixes itself: fail at once instead of spending the retries.
# Everything else (SFTP or database hiccups) falls through to the normal retries with backoff.
RETRY_POLICY = ExceptionRetryPolicy(
    rules=[
        RetryRule(
            exception=DataQualityError,
            action=RetryAction.FAIL,
            reason="Bad input data: a retry cannot fix it. Get a corrected file, then clear the task.",
        )
    ]
)

FAILURE_SUBJECT = "[Acme Payments] FAILED {{ ti.dag_id }}.{{ ti.task_id }} ({{ ti.run_id }})"
FAILURE_HTML = """
<h3>Settlement batch: a task failed</h3>
<table>
  <tr><td><b>DAG</b></td><td>{{ ti.dag_id }}</td></tr>
  <tr><td><b>Task</b></td><td>{{ ti.task_id }}</td></tr>
  <tr><td><b>Run</b></td><td>{{ ti.run_id }}</td></tr>
  <tr><td><b>Try</b></td><td>{{ ti.try_number }} of {{ ti.max_tries + 1 }}</td></tr>
  <tr><td><b>Error</b></td><td><pre>{{ error_type }}: {{ exception }}</pre></td></tr>
  <tr><td><b>Log</b></td><td><a href="{{ ti.log_url }}">{{ ti.log_url }}</a></td></tr>
</table>
<p><b>What to do:</b>
{% if ti.task_id.startswith("wait_for_") %}
The scheme file did not arrive before the cut-off. Chase the scheme. When the file lands, clear this
task and its downstream tasks to rerun the day.
{% elif ti.task_id == "validate_files" %}
A file failed validation (see the error above). Nothing was loaded for this day. Ask the scheme to
resend a corrected file, then clear validate_files and its downstream tasks.
{% else %}
Check the log. Every task is idempotent for its business date, so clearing it is always safe.
{% endif %}
</p>
"""

# Deadline callbacks get the run as the REST API's DAGRunResponse in JSON form (dag_run.dag_run_id,
# dates as ISO strings), not the task-context DagRun object.
DEADLINE_SUBJECT = (
    "[Acme Payments] DEADLINE MISSED {{ dag_run.dag_id }}"
    " business date {{ (dag_run.data_interval_start or '')[:10] }}"
)
DEADLINE_HTML = """
<h3>Settlement batch missed its deadline</h3>
<p>Run <b>{{ dag_run.dag_run_id }}</b> of <b>{{ dag_run.dag_id }}</b>
(business date <b>{{ (dag_run.data_interval_start or '')[:10] }}</b>) was not finished by
<b>{{ deadline.deadline_time }}</b> UTC. Downstream teams are waiting for the settlement figures.</p>
<p>The run keeps going; this alert only reports the missed deadline.</p>
"""


class FailureAlert:
    """Task failure callback: one email per failed task, sent through the SMTP provider's notifier."""

    def __init__(self, settings: Settings) -> None:
        self.to = list(settings.alert_emails)
        self.smtp_conn_id = settings.smtp_conn_id

    def __call__(self, context: Context) -> None:
        # The template sandbox cannot read exception.__class__, so pass the type name in.
        enriched = {**context, "error_type": type(context.get("exception")).__name__}
        # A fresh notifier per call, because notifiers render their template fields in place.
        SmtpNotifier(
            to=self.to,
            smtp_conn_id=self.smtp_conn_id,
            subject=FAILURE_SUBJECT,
            html_content=FAILURE_HTML,
        )(enriched)


def default_args(settings: Settings) -> dict[str, Any]:
    """Defaults for every task: owner, retries with exponential backoff, alerting."""
    return {
        "owner": OWNER,
        "retries": settings.retries,
        "retry_delay": settings.retry_delay,
        # Airflow >= 3.2 takes a multiplier here (it used to be a bool). Wait before retry n is
        # between d and 2d, with d = retry_delay * 2^(n-1), capped at max_retry_delay.
        "retry_exponential_backoff": 2.0,
        "max_retry_delay": settings.max_retry_delay,
        "retry_policy": RETRY_POLICY,
        "execution_timeout": timedelta(minutes=30),
        "on_failure_callback": FailureAlert(settings),
    }


def deadline_alert(settings: Settings) -> DeadlineAlert:
    """Deadline Alert (Airflow 3.1+ replacement for SLAs): email if the run is not done in time.

    ``logical_date`` is the start of the business day (the data interval start, D 04:00 UTC) and the
    run for day D starts one day later, so the deadline is 1 day + the allowed processing time.
    """
    return DeadlineAlert(
        reference=DeadlineReference.DAGRUN_LOGICAL_DATE,
        interval=timedelta(days=1) + settings.deadline_after_start,
        callback=AsyncCallback(
            SmtpNotifier,
            kwargs={
                "to": list(settings.alert_emails),
                "smtp_conn_id": settings.smtp_conn_id,
                "subject": DEADLINE_SUBJECT,
                "html_content": DEADLINE_HTML,
            },
        ),
    )


def business_date_of(context: Context) -> date:
    """The business date a daily_settlement run processes: the date of its data interval start.

    That holds for scheduled, catch-up and backfill runs, and for manual runs triggered with a
    logical date (Control-M: ordering a job for a specific ODAT).
    """
    start = context.get("data_interval_start")
    if start is None:
        raise ValueError(
            "This run has no data interval. Trigger it with a logical date: the business date to process."
        )
    return start.date()


def batch_deadline(context: Context, settings: Settings) -> datetime:
    """Wall-clock deadline of the run: scheduled start (data interval end) + allowed processing time."""
    end = context.get("data_interval_end")
    if end is None:
        raise ValueError("This run has no data interval, so it has no deadline.")
    return cast(datetime, end) + settings.deadline_after_start


@contextmanager
def target_db(settings: Settings) -> Iterator[Connection]:
    """psycopg 3 connection to the settlement warehouse, from the Airflow connection."""
    conn = cast(Connection, PostgresHook(postgres_conn_id=settings.target_conn_id).get_conn())
    conn.autocommit = True  # each write function opens its own explicit transaction
    try:
        yield conn
    finally:
        conn.close()
