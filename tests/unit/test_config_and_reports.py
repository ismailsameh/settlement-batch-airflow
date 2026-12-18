from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest

from acme_settlement.config import Settings
from acme_settlement.recon import Break, SchemeSummary
from acme_settlement.reports import (
    format_amount,
    format_delay,
    render_daily_markdown,
    render_weekly_markdown,
    week_bounds,
)

DAY = date(2026, 12, 10)  # a Thursday


def test_settings_defaults_and_env_overrides() -> None:
    default = Settings.from_env({})
    assert default == Settings()
    custom = Settings.from_env(
        {
            "SETTLEMENT_SCHEMES": "nova, orbit",
            "SETTLEMENT_START_DATE": "2026-12-01",
            "SETTLEMENT_FILE_WAIT_TIMEOUT_MINUTES": "15",
            "SETTLEMENT_DEADLINE_HOURS": "6",
            "SETTLEMENT_ALERT_EMAILS": "a@acme-payments.example,b@acme-payments.example",
            "SETTLEMENT_DATA_DIR": "/tmp/settlement",
            "SETTLEMENT_INBOUND_DIR": "/inbound/e2e/",
            "SETTLEMENT_RETRIES": "0",
            "SETTLEMENT_POKE_INTERVAL_SECONDS": "",  # empty means default
        }
    )
    assert custom.schemes == ("NOVA", "ORBIT")
    assert custom.file_wait_timeout == timedelta(minutes=15)
    assert custom.deadline_after_start == timedelta(hours=6)
    assert custom.alert_emails == ("a@acme-payments.example", "b@acme-payments.example")
    assert custom.inbound_dir == "/inbound/e2e"
    assert custom.retries == 0
    assert custom.poke_interval == default.poke_interval
    assert custom.staging_dir(DAY) == Path("/tmp/settlement/staging/business_date=2026-12-10")
    assert custom.weekly_report_dir(DAY) == Path("/tmp/settlement/reports/weekly/week=2026-W50")
    assert custom.remote_checksum_path("NOVA", DAY) == "/inbound/e2e/NOVA_20261210.dat.sha256"


@pytest.mark.parametrize(
    ("env", "message"),
    [
        ({"SETTLEMENT_SCHEMES": "NOVA,acme card"}, "SETTLEMENT_SCHEMES"),
        ({"SETTLEMENT_START_DATE": "10/12/2026"}, "YYYY-MM-DD"),
        ({"SETTLEMENT_DEADLINE_HOURS": "0"}, "must be > 0"),
        ({"SETTLEMENT_FILE_WAIT_TIMEOUT_MINUTES": "ten"}, "must be an integer"),
        ({"SETTLEMENT_START_DATE": "2026-12-10", "SETTLEMENT_END_DATE": "2026-12-01"}, "is before"),
    ],
)
def test_invalid_settings_fail_loudly(env: dict[str, str], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        Settings.from_env(env)


def summary(scheme: str, day: date = DAY, breaks: int = 0) -> SchemeSummary:
    return SchemeSummary(
        business_date=day,
        scheme=scheme,
        ledger_count=100,
        ledger_amount_minor=1_000_000,
        scheme_count=100,
        scheme_amount_minor=1_000_000,
        matched_count=100 - breaks,
        matched_amount_minor=990_000,
        missing_in_scheme_count=0,
        missing_in_ledger_count=0,
        amount_mismatch_count=breaks,
        attribute_mismatch_count=0,
        net_settlement_minor=950_000,
    )


def test_amount_and_delay_formatting() -> None:
    assert format_amount(123456789) == "1,234,567.89"
    assert format_amount(5) == "0.05"
    assert format_delay(timedelta(minutes=72)) == "1h 12m"
    assert format_delay(timedelta(minutes=9)) == "9m"


def test_daily_report_flags_late_batches_and_missing_schemes() -> None:
    deadline = datetime(2026, 12, 11, 8, 0, tzinfo=UTC)
    text = render_daily_markdown(
        business_date=DAY,
        summaries=[summary("NOVA", breaks=1)],
        breaks=[Break("NOVA", "NOVA-20261210-000007", "AMOUNT_MISMATCH", 1000, 1100)],
        expected_schemes=["NOVA", "ORBIT"],
        run_id="scheduled__2026-12-10T04:00:00+00:00",
        deadline=deadline,
        generated_at=deadline + timedelta(minutes=75),
    )
    assert "**LATE**: produced 1h 15m after the deadline" in text
    assert "**No data reconciled for:** ORBIT" in text
    assert "| NOVA | NOVA-20261210-000007 | AMOUNT_MISMATCH | 10.00 | 11.00 |" in text
    on_time = render_daily_markdown(
        business_date=DAY,
        summaries=[summary("NOVA")],
        breaks=[],
        expected_schemes=["NOVA"],
        run_id="r",
        deadline=deadline,
        generated_at=deadline - timedelta(hours=1),
    )
    assert "Status: On time" in on_time
    assert "No breaks" in on_time


def test_week_bounds_are_iso_weeks() -> None:
    assert week_bounds(DAY) == (date(2026, 12, 7), date(2026, 12, 13))
    assert week_bounds(date(2026, 12, 7)) == (date(2026, 12, 7), date(2026, 12, 13))


def test_weekly_report_is_partial_until_all_seven_days_are_in() -> None:
    monday = date(2026, 12, 7)
    generated = datetime(2026, 12, 14, 9, 0, tzinfo=UTC)
    partial = render_weekly_markdown(
        week_start=monday, summaries=[summary("NOVA", monday), summary("NOVA", DAY)], generated_at=generated
    )
    assert "PARTIAL (2 of 7 days reconciled" in partial
    full = render_weekly_markdown(
        week_start=monday,
        summaries=[summary("NOVA", monday + timedelta(days=i), breaks=1) for i in range(7)],
        generated_at=generated,
    )
    assert "FINAL (7 of 7 days reconciled)" in full
    assert "- AMOUNT_MISMATCH: 7" in full
