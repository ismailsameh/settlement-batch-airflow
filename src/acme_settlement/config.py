"""Batch settings, read from ``SETTLEMENT_*`` environment variables with safe local defaults."""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path

from acme_settlement.fileformat import checksum_file_name, data_file_name

DEFAULT_SCHEMES: tuple[str, ...] = ("NOVA", "ORBIT", "QUASAR")
_SCHEME_RE = re.compile(r"^[A-Z]{3,10}$")


@dataclass(frozen=True)
class Settings:
    """Everything an operator may tune without touching code.

    Environment variable names are the field names in upper case with a ``SETTLEMENT_`` prefix,
    for example ``SETTLEMENT_FILE_WAIT_TIMEOUT_MINUTES=30``.
    """

    schemes: tuple[str, ...] = DEFAULT_SCHEMES
    sftp_conn_id: str = "sftp_acme"
    inbound_dir: str = "/inbound"
    target_conn_id: str = "target_db"
    smtp_conn_id: str = "smtp_alerts"
    alert_emails: tuple[str, ...] = ("settlement-ops@acme-payments.example",)
    data_dir: Path = field(default_factory=lambda: Path("/opt/airflow/data"))
    # First business date the scheduler catches up from.
    start_date: date = date(2026, 12, 1)
    # Optional last business date to process (inclusive). Unset in normal operation.
    end_date: date | None = None
    # Daily batch start (UTC). The run that starts on day D+1 processes business date D.
    schedule_cron: str = "0 4 * * *"
    # The batch must be finished this long after its scheduled start.
    deadline_after_start: timedelta = timedelta(hours=4)
    # File watchers give up after this long (the file is then treated as missing).
    file_wait_timeout: timedelta = timedelta(hours=2)
    poke_interval: timedelta = timedelta(seconds=60)
    retries: int = 3
    retry_delay: timedelta = timedelta(seconds=60)
    max_retry_delay: timedelta = timedelta(minutes=10)

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Settings:
        """Build settings from ``SETTLEMENT_*`` variables. Empty values mean "use the default"."""
        source = os.environ if env is None else env
        default = cls()

        def get(name: str) -> str | None:
            value = source.get(f"SETTLEMENT_{name}", "").strip()
            return value or None

        def positive_int(name: str, fallback: int) -> int:
            raw = get(name)
            if raw is None:
                return fallback
            try:
                value = int(raw)
            except ValueError:
                raise ValueError(f"SETTLEMENT_{name} must be an integer, got {raw!r}") from None
            if value <= 0:
                raise ValueError(f"SETTLEMENT_{name} must be > 0, got {value}")
            return value

        schemes = default.schemes
        if raw_schemes := get("SCHEMES"):
            schemes = tuple(s.strip().upper() for s in raw_schemes.split(",") if s.strip())
        bad = [s for s in schemes if not _SCHEME_RE.match(s)]
        if not schemes or bad:
            raise ValueError(f"SETTLEMENT_SCHEMES must be 3-10 capital letters per scheme, got {bad}")

        def iso_date(name: str) -> date | None:
            raw = get(name)
            if raw is None:
                return None
            try:
                return date.fromisoformat(raw)
            except ValueError:
                raise ValueError(f"SETTLEMENT_{name} must be YYYY-MM-DD, got {raw!r}") from None

        start_date = iso_date("START_DATE") or default.start_date
        end_date = iso_date("END_DATE")
        if end_date is not None and end_date < start_date:
            raise ValueError(f"SETTLEMENT_END_DATE {end_date} is before SETTLEMENT_START_DATE {start_date}")

        emails = default.alert_emails
        if raw_emails := get("ALERT_EMAILS"):
            emails = tuple(e.strip() for e in raw_emails.split(",") if e.strip())

        retries_raw = get("RETRIES")
        retries = default.retries if retries_raw is None else int(retries_raw)

        return cls(
            schemes=schemes,
            sftp_conn_id=get("SFTP_CONN_ID") or default.sftp_conn_id,
            inbound_dir=(get("INBOUND_DIR") or default.inbound_dir).rstrip("/") or "/",
            target_conn_id=get("TARGET_CONN_ID") or default.target_conn_id,
            smtp_conn_id=get("SMTP_CONN_ID") or default.smtp_conn_id,
            alert_emails=emails,
            data_dir=Path(get("DATA_DIR") or default.data_dir),
            start_date=start_date,
            end_date=end_date,
            schedule_cron=get("SCHEDULE_CRON") or default.schedule_cron,
            deadline_after_start=timedelta(
                hours=positive_int(
                    "DEADLINE_HOURS", int(default.deadline_after_start.total_seconds()) // 3600
                )
            ),
            file_wait_timeout=timedelta(
                minutes=positive_int(
                    "FILE_WAIT_TIMEOUT_MINUTES", int(default.file_wait_timeout.total_seconds()) // 60
                )
            ),
            poke_interval=timedelta(
                seconds=positive_int("POKE_INTERVAL_SECONDS", int(default.poke_interval.total_seconds()))
            ),
            retries=retries,
            retry_delay=timedelta(
                seconds=positive_int("RETRY_DELAY_SECONDS", int(default.retry_delay.total_seconds()))
            ),
            max_retry_delay=default.max_retry_delay,
        )

    # Date-partitioned locations. Each run writes only under its own business date, so a rerun
    # overwrites its own files and never touches another day's.
    def staging_dir(self, business_date: date) -> Path:
        return self.data_dir / "staging" / f"business_date={business_date.isoformat()}"

    def report_dir(self, business_date: date) -> Path:
        return self.data_dir / "reports" / f"business_date={business_date.isoformat()}"

    def weekly_report_dir(self, week_start: date) -> Path:
        iso = week_start.isocalendar()
        return self.data_dir / "reports" / "weekly" / f"week={iso.year}-W{iso.week:02d}"

    def remote_data_path(self, scheme: str, business_date: date) -> str:
        return f"{self.inbound_dir}/{data_file_name(scheme, business_date)}"

    def remote_checksum_path(self, scheme: str, business_date: date) -> str:
        return f"{self.inbound_dir}/{checksum_file_name(scheme, business_date)}"
