"""End-to-end: simulator -> SFTP -> daily_settlement -> Postgres -> report and emails.

Runs the real DAG in-process with ``dag.test()`` against real services:

* SFTP server:  E2E_SFTP_HOST, E2E_SFTP_PORT, E2E_SFTP_USER, E2E_SFTP_PASSWORD
* Postgres:     E2E_TARGET_ADMIN_DSN, a role allowed to CREATE DATABASE (the test uses its own DB)
* SMTP:         E2E_SMTP_HOST, E2E_SMTP_PORT, read back through Mailpit (E2E_MAILPIT_URL) or
                through the maildir written by scripts/smtp_sink.py (E2E_MAILDIR)

``make test`` provides all of these from docker-compose, and so does CI. Without them, skipped.
"""

from __future__ import annotations

import email
import json
import os
import subprocess
import sys
import time
import urllib.request
import uuid
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from email.message import EmailMessage
from email.policy import default as default_policy
from pathlib import Path
from typing import Any

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from acme_settlement.simulator import SftpDropZone, SftpTarget, run_simulation

ROOT = Path(__file__).resolve().parents[2]
REQUIRED = ("E2E_SFTP_HOST", "E2E_SFTP_USER", "E2E_SFTP_PASSWORD", "E2E_TARGET_ADMIN_DSN", "E2E_SMTP_HOST")
MISSING = [name for name in REQUIRED if not os.environ.get(name)]
if not (os.environ.get("E2E_MAILPIT_URL") or os.environ.get("E2E_MAILDIR")):
    MISSING.append("E2E_MAILPIT_URL or E2E_MAILDIR")

pytestmark = [
    pytest.mark.e2e,
    pytest.mark.skipif(bool(MISSING), reason=f"end-to-end services not configured: {', '.join(MISSING)}"),
]

SCHEMES = ("NOVA", "ORBIT", "QUASAR")
SEED = 2031
HAPPY_DAY = date(2031, 3, 3)
BAD_DAY = date(2031, 3, 4)


# --- reading the alert mailbox ------------------------------------------------------------------


@dataclass(frozen=True)
class Mail:
    subject: str
    body: str


def mails_from_mailpit(base_url: str, recipient: str) -> list[Mail]:
    def get(path: str) -> Any:
        with urllib.request.urlopen(f"{base_url.rstrip('/')}{path}", timeout=10) as response:
            return json.load(response)

    mails = []
    for summary in get("/api/v1/messages?limit=500")["messages"]:
        if any(to.get("Address") == recipient for to in summary.get("To") or []):
            message = get(f"/api/v1/message/{summary['ID']}")
            mails.append(Mail(message["Subject"], message.get("HTML") or message.get("Text") or ""))
    return mails


def mails_from_maildir(maildir: Path, recipient: str) -> list[Mail]:
    mails = []
    for path in sorted(maildir.glob("*.eml")):
        message = email.message_from_bytes(path.read_bytes(), policy=default_policy)
        assert isinstance(message, EmailMessage)
        if recipient in str(message["To"]):
            part = message.get_body(preferencelist=("html", "plain"))
            mails.append(Mail(str(message["Subject"]), part.get_content() if part else ""))
    return mails


def wait_for_mail(recipient: str, subject_part: str, timeout: float = 15.0) -> Mail:
    deadline = time.monotonic() + timeout
    while True:
        if url := os.environ.get("E2E_MAILPIT_URL"):
            mails = mails_from_mailpit(url, recipient)
        else:
            mails = mails_from_maildir(Path(os.environ["E2E_MAILDIR"]), recipient)
        for mail in mails:
            if subject_part in mail.subject:
                return mail
        if time.monotonic() > deadline:
            raise AssertionError(
                f"no mail to {recipient} with {subject_part!r}; got {[m.subject for m in mails]}"
            )
        time.sleep(0.5)


# --- environment --------------------------------------------------------------------------------


@dataclass(frozen=True)
class E2E:
    dsn: str
    sftp: SftpTarget
    data_dir: Path
    recipient: str


@pytest.fixture(scope="module")
def e2e(tmp_path_factory: pytest.TempPathFactory) -> Iterator[E2E]:
    token = uuid.uuid4().hex[:8]
    admin_dsn = os.environ["E2E_TARGET_ADMIN_DSN"]
    db_name = f"settlement_e2e_{token}"
    with psycopg.connect(admin_dsn, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(db_name)))
    admin = conninfo_to_dict(admin_dsn)
    sftp = SftpTarget(
        host=os.environ["E2E_SFTP_HOST"],
        port=int(os.environ.get("E2E_SFTP_PORT", "22")),
        username=os.environ["E2E_SFTP_USER"],
        password=os.environ["E2E_SFTP_PASSWORD"],
        inbound_dir=f"/inbound/e2e-{token}",
    )
    env = E2E(
        dsn=make_conninfo(admin_dsn, dbname=db_name),
        sftp=sftp,
        data_dir=tmp_path_factory.mktemp("settlement-data"),
        recipient=f"e2e-{token}@acme-payments.example",
    )
    settings_env = {
        "SETTLEMENT_INBOUND_DIR": sftp.inbound_dir,
        "SETTLEMENT_DATA_DIR": str(env.data_dir),
        "SETTLEMENT_ALERT_EMAILS": env.recipient,
        "SETTLEMENT_FILE_WAIT_TIMEOUT_MINUTES": "3",
        "SETTLEMENT_POKE_INTERVAL_SECONDS": "2",
        "SETTLEMENT_RETRIES": "1",
        "SETTLEMENT_RETRY_DELAY_SECONDS": "1",
        "AIRFLOW_CONN_SFTP_ACME": json.dumps(
            {
                "conn_type": "sftp",
                "host": sftp.host,
                "port": sftp.port,
                "login": sftp.username,
                "password": sftp.password,
                "extra": {"no_host_key_check": True},
            }
        ),
        "AIRFLOW_CONN_TARGET_DB": json.dumps(
            {
                "conn_type": "postgres",
                "host": admin.get("host", "localhost"),
                "port": int(admin.get("port") or 5432),
                "login": admin.get("user"),
                "password": admin.get("password"),
                "schema": db_name,
            }
        ),
        "AIRFLOW_CONN_SMTP_ALERTS": json.dumps(
            {
                "conn_type": "smtp",
                "host": os.environ["E2E_SMTP_HOST"],
                "port": int(os.environ.get("E2E_SMTP_PORT", "1025")),
                "extra": {
                    "from_email": "settlement-batch@acme-payments.example",
                    "disable_tls": True,
                    "disable_ssl": True,
                    "timeout": 10,
                    "retry_limit": 1,
                },
            }
        ),
    }
    with pytest.MonkeyPatch.context() as mp:
        for key, value in settings_env.items():
            mp.setenv(key, value)
        # dag.test() records runs in the Airflow metadata DB (a throwaway SQLite DB in tests).
        subprocess.run([sys.executable, "-m", "airflow", "db", "migrate"], check=True, capture_output=True)
        yield env
    with psycopg.connect(admin_dsn, autocommit=True) as conn:
        conn.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(db_name)))
    with SftpDropZone(sftp) as zone:
        for name in zone.sftp.listdir(sftp.inbound_dir):
            zone.remove(name)
        zone.sftp.rmdir(sftp.inbound_dir)


def run_daily_settlement(business_date: date) -> Any:
    """Parse the DAG with the test settings and run one business date in-process."""
    from airflow.dag_processing.dagbag import DagBag

    bag = DagBag(dag_folder=ROOT / "dags" / "daily_settlement.py")
    assert bag.import_errors == {}
    dag: Any = bag.dags["daily_settlement"]  # an SDK DAG object at parse time
    # A manual run processes the last complete interval before its logical date, so the run for
    # business date D is triggered at D+1 04:00 UTC, exactly like the scheduled run.
    logical_date = datetime(business_date.year, business_date.month, business_date.day, 4, tzinfo=UTC)
    return dag.test(logical_date=logical_date + timedelta(days=1))


def task_states(dag_run: Any) -> dict[str, str]:
    return {ti.task_id: str(ti.state) for ti in dag_run.get_task_instances()}


def query(dsn: str, statement: str, *params: Any) -> list[tuple[Any, ...]]:
    with psycopg.connect(dsn) as conn:
        return conn.execute(statement.encode(), params).fetchall()


# --- tests --------------------------------------------------------------------------------------


def test_happy_path_waits_for_a_late_file_and_reconciles_exactly(e2e: E2E) -> None:
    common: dict[str, Any] = {"dates": [HAPPY_DAY], "seed": SEED, "sftp": e2e.sftp, "dsn": e2e.dsn}
    on_time = run_simulation(
        schemes=("NOVA", "QUASAR"), scenario="on_time", min_txns=150, max_txns=250, log=print, **common
    )
    arrivals: list[datetime] = []

    def log_late(message: str) -> None:
        print(message)
        if message.startswith("Late file arrived"):
            arrivals.append(datetime.now(UTC))

    late = run_simulation(
        schemes=("ORBIT",),
        scenario="late",
        late_seconds=20,
        block_on_late=False,
        min_txns=150,
        max_txns=250,
        log=log_late,
        **common,
    )

    dag_run = run_daily_settlement(HAPPY_DAY)
    late.wait_for_late_files(timeout=60)

    states = task_states(dag_run)
    assert str(dag_run.state) == "success", states
    assert set(states.values()) == {"success"}
    # The run was already waiting when the late ORBIT file landed, and only then moved on.
    [arrived] = arrivals
    orbit_watch = next(ti for ti in dag_run.get_task_instances() if ti.task_id == "wait_for_orbit")
    assert dag_run.start_date < arrived <= orbit_watch.end_date

    # The SQL reconciliation finds exactly the breaks the simulator planted, scheme by scheme.
    rows = query(
        e2e.dsn,
        "SELECT scheme, matched_count, missing_in_scheme_count, missing_in_ledger_count,"
        " amount_mismatch_count FROM settlement.recon_summary WHERE business_date = %s ORDER BY scheme",
        HAPPY_DAY,
    )
    expected = {
        **{s: on_time.expected(HAPPY_DAY, s) for s in ("NOVA", "QUASAR")},
        "ORBIT": late.expected(HAPPY_DAY, "ORBIT"),
    }
    assert rows == [
        (
            s,
            expected[s].matched,
            expected[s].missing_in_scheme,
            expected[s].missing_in_ledger,
            expected[s].amount_mismatch,
        )
        for s in SCHEMES
    ]

    report = e2e.data_dir / "reports" / f"business_date={HAPPY_DAY}" / "settlement_report.md"
    assert f"Business date: **{HAPPY_DAY}**" in report.read_text()
    assert (report.parent / "recon_breaks.csv").exists()
    mail = wait_for_mail(e2e.recipient, f"Settlement {HAPPY_DAY}")
    assert "[LATE]" not in mail.subject  # the 2031 deadline is far away

    # Idempotent: running the same business date again changes nothing.
    loaded_before = query(e2e.dsn, "SELECT count(*), sum(amount_minor) FROM settlement.scheme_transactions")
    rerun = run_daily_settlement(HAPPY_DAY)
    assert str(rerun.state) == "success"
    assert (
        query(e2e.dsn, "SELECT count(*), sum(amount_minor) FROM settlement.scheme_transactions")
        == loaded_before
    )
    assert query(
        e2e.dsn, "SELECT count(*) FROM settlement.file_receipts WHERE business_date = %s", HAPPY_DAY
    ) == [(3,)]


def test_bad_trailer_stops_the_day_until_a_corrected_file_is_rerun(e2e: E2E) -> None:
    common: dict[str, Any] = {
        "dates": [BAD_DAY],
        "seed": SEED,
        "sftp": e2e.sftp,
        "dsn": e2e.dsn,
        "log": print,
    }
    run_simulation(schemes=("NOVA", "ORBIT"), scenario="on_time", min_txns=150, max_txns=250, **common)
    run_simulation(schemes=("QUASAR",), scenario="bad_trailer", min_txns=150, max_txns=250, **common)

    dag_run = run_daily_settlement(BAD_DAY)
    states = task_states(dag_run)
    assert str(dag_run.state) == "failed"
    assert states["validate_files"] == "failed"
    validate = next(ti for ti in dag_run.get_task_instances() if ti.task_id == "validate_files")
    assert validate.try_number == 1  # retry policy: bad data fails at once, no retries spent
    for scheme in SCHEMES:
        assert states[f"{scheme.lower()}.load"] == "upstream_failed"
    assert states["reconcile"] == "upstream_failed"
    # All-or-nothing gate: not even the two good files were loaded.
    assert query(
        e2e.dsn, "SELECT count(*) FROM settlement.scheme_transactions WHERE business_date = %s", BAD_DAY
    ) == [(0,)]

    alert = wait_for_mail(e2e.recipient, "FAILED daily_settlement.validate_files")
    assert "DataQualityError: QUASAR_20310304.dat: trailer says" in alert.body

    # The scheme resends a corrected file; rerunning the day now succeeds (Control-M: rerun).
    run_simulation(schemes=("QUASAR",), scenario="on_time", min_txns=150, max_txns=250, **common)
    rerun = run_daily_settlement(BAD_DAY)
    assert str(rerun.state) == "success", task_states(rerun)
    assert query(
        e2e.dsn, "SELECT count(*) FROM settlement.recon_summary WHERE business_date = %s", BAD_DAY
    ) == [(3,)]
