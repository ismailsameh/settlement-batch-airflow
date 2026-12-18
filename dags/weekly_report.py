"""weekly_report: week-to-date settlement report, triggered by data-aware scheduling.

No cron here. The DAG is scheduled on the ``acme_daily_recon`` asset, so it runs each time
``daily_settlement`` reconciles a business date. It rebuilds the report of that date's ISO week
(Monday to Sunday): PARTIAL until all seven days are reconciled, then FINAL.
"""

from __future__ import annotations

import html
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pendulum
from airflow.providers.smtp.hooks.smtp import SmtpHook
from airflow.sdk import dag, get_current_context, task
from airflow.sdk.exceptions import AirflowSkipException

from acme_settlement.config import Settings
from acme_settlement.orchestration import DAILY_RECON, default_args, target_db
from acme_settlement.reports import build_weekly_report, format_amount, week_bounds

SETTINGS = Settings.from_env()
START = SETTINGS.start_date


@dag(
    dag_id="weekly_report",
    description="Week-to-date settlement report, rebuilt whenever a business date is reconciled",
    schedule=[DAILY_RECON],  # data-aware scheduling: in-condition = the daily asset
    start_date=pendulum.datetime(START.year, START.month, START.day, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=default_args(SETTINGS),
    is_paused_upon_creation=False,
    tags=["settlement", "acme-payments", "control-m-style"],
    doc_md=__doc__,
)
def weekly_report() -> None:
    @task(pool="target_db")
    def weeks_to_rebuild() -> list[str]:
        """Mondays of the ISO weeks touched by the asset events that triggered this run."""
        days: set[date] = set()
        for events in get_current_context()["triggering_asset_events"].values():
            for event in events:
                if business_date := (event.extra or {}).get("business_date"):
                    days.add(date.fromisoformat(str(business_date)))
        if not days:  # manual run: rebuild the week of the latest reconciled day
            with target_db(SETTINGS) as conn:
                row = conn.execute("SELECT max(business_date) FROM settlement.recon_summary").fetchone()
            if row is None or row[0] is None:
                raise AirflowSkipException("Nothing has been reconciled yet")
            days.add(row[0])
        return sorted({week_bounds(day)[0].isoformat() for day in days})

    @task(pool="target_db")
    def build(week_start: str) -> dict[str, Any]:
        """Write weekly_report.md for one ISO week."""
        monday = date.fromisoformat(week_start)
        with target_db(SETTINGS) as conn:
            report = build_weekly_report(
                conn,
                any_day=monday,
                out_dir=SETTINGS.weekly_report_dir(monday),
                generated_at=datetime.now(UTC),
            )
        return report.to_dict()

    @task
    def send(report: dict[str, Any]) -> str:
        """Email the weekly report."""
        state = "FINAL" if report["is_final"] else f"PARTIAL {len(report['days_reconciled'])}/7"
        subject = (
            f"[Acme Payments] Weekly settlement {report['week_start']} to {report['week_end']} ({state}): "
            f"{report['total_breaks']} breaks, net {format_amount(report['net_settlement_minor'])} USD"
        )
        body = Path(report["markdown_path"]).read_text(encoding="utf-8")
        with SmtpHook(smtp_conn_id=SETTINGS.smtp_conn_id) as smtp:
            smtp.send_email_smtp(
                to=list(SETTINGS.alert_emails),
                subject=subject,
                html_content=f"<pre>{html.escape(body)}</pre>",
                files=[report["markdown_path"]],
            )
        return subject

    # Dynamic task mapping: usually one week, two when the triggering events span a week boundary.
    send.expand(report=build.expand(week_start=weeks_to_rebuild()))


weekly_report()
