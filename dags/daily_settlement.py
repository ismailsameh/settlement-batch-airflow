"""daily_settlement: the nightly card-scheme settlement batch of Acme Payments.

The run for business date D (its data interval start) begins at D+1 04:00 UTC:

1. ``resolve_business_date``: works out D and the trigger file each scheme must deliver.
2. ``wait_for_<scheme>``: deferred SFTP sensors wait for each ``.sha256`` trigger file.
3. ``validate_files``: checksum, header and trailer checks for every file. Nothing is loaded
   unless every file passes (all-or-nothing gate).
4. ``<scheme>.download`` -> ``<scheme>.parse`` -> ``<scheme>.load``: one lane per scheme.
5. ``reconcile``: SQL reconciliation of the scheme records against Acme's ledger. Emits the
   ``acme_daily_recon`` asset, which triggers ``weekly_report``.
6. ``build_report`` -> ``notify``: daily report by email, flagged [LATE] after the deadline.

Every task is idempotent for its business date. Control-M mapping: docs/CONTROL_M_MAPPING.md.
"""

from __future__ import annotations

import html
import logging
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, cast

import pendulum
from airflow.providers.sftp.hooks.sftp import SFTPHook
from airflow.providers.sftp.sensors.sftp import SFTPSensor
from airflow.providers.smtp.hooks.smtp import SmtpHook
from airflow.sdk import CronDataIntervalTimetable, TaskGroup, dag, get_current_context, task

from acme_settlement import db, recon
from acme_settlement.config import Settings
from acme_settlement.errors import DataQualityError
from acme_settlement.fileformat import data_file_name, write_load_csv
from acme_settlement.orchestration import (
    DAILY_RECON,
    batch_deadline,
    business_date_of,
    deadline_alert,
    default_args,
    target_db,
)
from acme_settlement.reports import build_daily_report, format_amount
from acme_settlement.validation import (
    FileCheck,
    parse_settlement_file,
    raise_for_problems,
    sha256_hex,
    validate_settlement_file,
)

log = logging.getLogger(__name__)
SETTINGS = Settings.from_env()
START, END = SETTINGS.start_date, SETTINGS.end_date


@dag(
    dag_id="daily_settlement",
    description="Nightly settlement of the card-scheme files against Acme's ledger",
    schedule=CronDataIntervalTimetable(SETTINGS.schedule_cron, timezone="UTC"),
    start_date=pendulum.datetime(START.year, START.month, START.day, tz="UTC"),
    # Optional SETTLEMENT_END_DATE: last business date to process (used to replay a fixed window).
    end_date=pendulum.datetime(END.year, END.month, END.day, 23, 59, 59, tz="UTC") if END else None,
    catchup=True,  # missed business dates are run, oldest first
    max_active_runs=1,  # one business date at a time
    dagrun_timeout=timedelta(hours=12),
    default_args=default_args(SETTINGS),
    deadline=deadline_alert(SETTINGS),
    is_paused_upon_creation=False,
    tags=["settlement", "acme-payments", "control-m-style"],
    doc_md=__doc__,
)
def daily_settlement() -> None:
    @task(multiple_outputs=True)
    def resolve_business_date() -> dict[str, str]:
        """Business date of this run and the trigger file each scheme must deliver for it."""
        context = get_current_context()
        day = business_date_of(context)
        result = {"business_date": day.isoformat(), "deadline": batch_deadline(context, SETTINGS).isoformat()}
        for scheme in SETTINGS.schemes:
            result[scheme] = SETTINGS.remote_checksum_path(scheme, day)
        log.info("Business date %s, deadline %s", result["business_date"], result["deadline"])
        return result

    @task(pool="sftp_sessions")
    def validate_files(business_date: str) -> dict[str, dict[str, Any]]:
        """Checksum, header and trailer checks for every scheme file; all must pass before any load."""
        day = date.fromisoformat(business_date)
        checks: list[FileCheck] = []
        with SFTPHook(ssh_conn_id=SETTINGS.sftp_conn_id).get_managed_conn() as sftp:
            for scheme in SETTINGS.schemes:
                data_path = SETTINGS.remote_data_path(scheme, day)
                try:
                    with sftp.open(data_path, "rb") as handle:
                        data = handle.read()
                    with sftp.open(SETTINGS.remote_checksum_path(scheme, day), "rb") as handle:
                        checksum = handle.read().decode("utf-8", errors="replace")
                except FileNotFoundError:
                    problem = f"{data_path}: trigger file arrived but the data file is missing"
                    checks.append(FileCheck(scheme, day, data_path, 0, "", 0, 0, (problem,)))
                    continue
                check = validate_settlement_file(
                    scheme=scheme, business_date=day, data=data, checksum_text=checksum
                )
                log.info(
                    "%s: %s records, total %s, sha256 %s, %s",
                    check.file_name,
                    check.record_count,
                    check.total_amount_minor,
                    check.sha256[:12],
                    "OK" if check.ok else f"{len(check.problems)} problem(s)",
                )
                checks.append(check)
        raise_for_problems(checks)  # DataQualityError -> retry policy fails the task at once
        return {check.scheme: check.to_dict() for check in checks}

    @task(pool="target_db")
    def prepare_target(business_date: str) -> str:
        """Create the warehouse schema (idempotent) and this business date's partition."""
        with target_db(SETTINGS) as conn:
            db.ensure_schema(conn)
            return db.ensure_partition(conn, date.fromisoformat(business_date))

    @task(pool="sftp_sessions")
    def download(scheme: str, business_date: str, manifest: dict[str, dict[str, Any]]) -> str:
        """Copy the validated file into the date-partitioned staging area; re-check its digest."""
        day = date.fromisoformat(business_date)
        target = SETTINGS.staging_dir(day) / data_file_name(scheme, day)
        target.parent.mkdir(parents=True, exist_ok=True)
        partial = target.with_name(f"{target.name}.part")
        SFTPHook(ssh_conn_id=SETTINGS.sftp_conn_id).retrieve_file(
            SETTINGS.remote_data_path(scheme, day), str(partial)
        )
        digest = sha256_hex(partial.read_bytes())
        if digest != manifest[scheme]["sha256"]:
            partial.unlink()
            raise DataQualityError([f"{target.name}: file changed on the server after validation"])
        partial.replace(target)  # overwrite: a rerun replaces only this day's file
        return str(target)

    @task
    def parse(staged_path: str) -> dict[str, Any]:
        """Turn the raw scheme file into the normalized CSV that the load step COPYs."""
        staged = Path(staged_path)
        parsed = parse_settlement_file(staged.read_bytes())
        csv_path = staged.with_suffix(".csv")
        return {"csv_path": str(csv_path), "rows": write_load_csv(parsed.details, csv_path)}

    @task(pool="target_db")
    def load(
        scheme: str, business_date: str, parsed: dict[str, Any], manifest: dict[str, dict[str, Any]]
    ) -> int:
        """Replace this scheme's rows for the business date (DELETE + COPY in one transaction)."""
        check = manifest[scheme]
        with target_db(SETTINGS) as conn:
            result = db.load_scheme_csv(
                conn,
                business_date=date.fromisoformat(business_date),
                scheme=scheme,
                csv_path=Path(parsed["csv_path"]),
                file_name=check["file_name"],
                sha256=check["sha256"],
                record_count=check["record_count"],
                total_amount_minor=check["total_amount_minor"],
            )
        if result.rows_loaded != check["record_count"]:
            raise DataQualityError(
                [f"{scheme}: loaded {result.rows_loaded} rows but the file has {check['record_count']}"]
            )
        log.info("%s: loaded %s rows (replaced %s)", scheme, result.rows_loaded, result.rows_replaced)
        return result.rows_loaded

    @task(pool="target_db", outlets=[DAILY_RECON])
    def reconcile(business_date: str, loaded_rows: list[int]) -> list[dict[str, Any]]:
        """Fan-in: reconcile every scheme against the ledger in SQL, then announce the daily data."""
        with target_db(SETTINGS) as conn:
            summaries = recon.reconcile(conn, date.fromisoformat(business_date))
        breaks = sum(s.break_count for s in summaries)
        log.info("Reconciled %s scheme records: %s breaks", sum(loaded_rows), breaks)
        # Extra on the asset event tells weekly_report which business date landed.
        get_current_context()["outlet_events"][DAILY_RECON].extra = {
            "business_date": business_date,
            "breaks": breaks,
        }
        return [s.to_dict() for s in summaries]

    @task
    def build_report(business_date: str) -> dict[str, Any]:
        """Write the daily report (Markdown) and the full list of breaks (CSV)."""
        context = get_current_context()
        day = date.fromisoformat(business_date)
        with target_db(SETTINGS) as conn:
            report = build_daily_report(
                conn,
                business_date=day,
                expected_schemes=SETTINGS.schemes,
                out_dir=SETTINGS.report_dir(day),
                run_id=context["run_id"],
                deadline=batch_deadline(context, SETTINGS),
                generated_at=datetime.now(UTC),
            )
        return report.to_dict()

    @task
    def notify(report: dict[str, Any]) -> dict[str, Any]:
        """Email the report. The subject says [LATE] when the batch finished after its deadline."""
        late = datetime.now(UTC) > datetime.fromisoformat(report["deadline"])
        subject = (
            f"[Acme Payments] {'[LATE] ' if late else ''}Settlement {report['business_date']}: "
            f"{report['total_breaks']} breaks, net {format_amount(report['net_settlement_minor'])} USD"
        )
        body = Path(report["markdown_path"]).read_text(encoding="utf-8")
        with SmtpHook(smtp_conn_id=SETTINGS.smtp_conn_id) as smtp:
            smtp.send_email_smtp(
                to=list(SETTINGS.alert_emails),
                subject=subject,
                html_content=f"<pre>{html.escape(body)}</pre>",
                files=[report["markdown_path"], report["breaks_csv_path"]],
            )
        log.info("Sent: %s", subject)
        return {"late": late, "subject": subject}

    run = resolve_business_date()
    business_date = cast(str, run["business_date"])  # XComArg, resolved at run time

    watchers = [
        SFTPSensor(
            task_id=f"wait_for_{scheme.lower()}",
            doc_md=f"File watcher: waits for the {scheme} trigger file of the business date.",
            sftp_conn_id=SETTINGS.sftp_conn_id,
            path=cast(str, run[scheme]),
            deferrable=True,  # waits in the triggerer, holding no worker slot
            poke_interval=SETTINGS.poke_interval.total_seconds(),
            timeout=SETTINGS.file_wait_timeout.total_seconds(),
            execution_timeout=SETTINGS.file_wait_timeout + timedelta(minutes=5),
        )
        for scheme in SETTINGS.schemes
    ]

    manifest = validate_files(business_date)
    for watcher in watchers:
        watcher >> manifest
    prepared = prepare_target(business_date)

    loads = []
    for scheme in SETTINGS.schemes:
        with TaskGroup(group_id=scheme.lower(), tooltip=f"{scheme}: download, parse, load"):
            staged = download(scheme, business_date, manifest)
            loaded = load(scheme, business_date, parse(staged), manifest)
            prepared >> loaded
        loads.append(loaded)

    reconciled = reconcile(business_date, loads)
    report = build_report(business_date)
    reconciled >> report
    notify(report)


daily_settlement()
