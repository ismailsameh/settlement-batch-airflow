"""Daily and weekly settlement reports (Markdown + CSV) in date-partitioned folders."""

from __future__ import annotations

import csv
from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

from acme_settlement.db import Connection
from acme_settlement.recon import BREAK_TYPES, Break, SchemeSummary, fetch_breaks, fetch_summaries

CURRENCY = "USD"


def format_amount(amount_minor: int) -> str:
    """12345678 -> '123,456.78' (minor units to a display amount, no float rounding)."""
    return f"{Decimal(amount_minor).scaleb(-2):,.2f}"


def format_delay(delta: timedelta) -> str:
    minutes = int(delta.total_seconds() // 60)
    hours, minutes = divmod(minutes, 60)
    return f"{hours}h {minutes:02d}m" if hours else f"{minutes}m"


def _write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    tmp.replace(path)


# --- daily ------------------------------------------------------------------------------------


@dataclass(frozen=True)
class DailyReport:
    business_date: date
    markdown_path: Path
    breaks_csv_path: Path
    scheme_transactions: int
    total_breaks: int
    net_settlement_minor: int
    missing_schemes: tuple[str, ...]
    late: bool
    deadline: datetime

    def to_dict(self) -> dict[str, Any]:
        return {
            "business_date": self.business_date.isoformat(),
            "markdown_path": str(self.markdown_path),
            "breaks_csv_path": str(self.breaks_csv_path),
            "scheme_transactions": self.scheme_transactions,
            "total_breaks": self.total_breaks,
            "net_settlement_minor": self.net_settlement_minor,
            "missing_schemes": list(self.missing_schemes),
            "late": self.late,
            "deadline": self.deadline.isoformat(),
        }


def render_daily_markdown(
    *,
    business_date: date,
    summaries: Sequence[SchemeSummary],
    breaks: Sequence[Break],
    expected_schemes: Iterable[str],
    run_id: str,
    deadline: datetime,
    generated_at: datetime,
    max_breaks_listed: int = 50,
) -> str:
    late = generated_at > deadline
    status = (
        f"**LATE**: produced {format_delay(generated_at - deadline)} after the deadline"
        if late
        else "On time"
    )
    reported = {s.scheme for s in summaries}
    missing = [s for s in expected_schemes if s not in reported]
    lines = [
        "# Acme Payments: daily settlement report",
        "",
        f"- Business date: **{business_date.isoformat()}**",
        f"- Deadline: {deadline:%Y-%m-%d %H:%M} UTC. Status: {status}",
        f"- Generated: {generated_at:%Y-%m-%d %H:%M:%S} UTC by run `{run_id}`",
        "",
        "## Control totals by scheme",
        "",
        "| Scheme | Ledger txns | Scheme txns | Matched | Missing in scheme | Missing in ledger "
        f"| Amount mismatch | Other mismatch | Net settlement ({CURRENCY}) |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for s in summaries:
        lines.append(
            f"| {s.scheme} | {s.ledger_count:,} | {s.scheme_count:,} | {s.matched_count:,} "
            f"| {s.missing_in_scheme_count} | {s.missing_in_ledger_count} | {s.amount_mismatch_count} "
            f"| {s.attribute_mismatch_count} | {format_amount(s.net_settlement_minor)} |"
        )

    def total(attr: str) -> int:
        return sum(int(getattr(s, attr)) for s in summaries)

    lines.append(
        f"| **Total** | {total('ledger_count'):,} | {total('scheme_count'):,} | {total('matched_count'):,} "
        f"| {total('missing_in_scheme_count')} | {total('missing_in_ledger_count')} "
        f"| {total('amount_mismatch_count')} | {total('attribute_mismatch_count')} "
        f"| {format_amount(total('net_settlement_minor'))} |"
    )
    if missing:
        lines += ["", f"**No data reconciled for:** {', '.join(missing)}"]

    lines += ["", f"## Breaks ({len(breaks)})", ""]
    if not breaks:
        lines.append("No breaks: every ledger transaction matched its scheme record.")
    else:
        lines += [
            "| Scheme | Transaction | Break | Ledger amount | Scheme amount |",
            "|---|---|---|---:|---:|",
        ]
        for b in breaks[:max_breaks_listed]:
            ledger = "" if b.ledger_amount_minor is None else format_amount(b.ledger_amount_minor)
            scheme = "" if b.scheme_amount_minor is None else format_amount(b.scheme_amount_minor)
            lines.append(f"| {b.scheme} | {b.txn_id} | {b.break_type} | {ledger} | {scheme} |")
        if len(breaks) > max_breaks_listed:
            lines.append(f"\n... {len(breaks) - max_breaks_listed} more in `recon_breaks.csv`.")
    return "\n".join(lines) + "\n"


def write_breaks_csv(breaks: Iterable[Break], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".csv.tmp")
    with tmp.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(("scheme", "txn_id", "break_type", "ledger_amount_minor", "scheme_amount_minor"))
        for b in breaks:
            writer.writerow((b.scheme, b.txn_id, b.break_type, b.ledger_amount_minor, b.scheme_amount_minor))
    tmp.replace(path)


def build_daily_report(
    conn: Connection,
    *,
    business_date: date,
    expected_schemes: Sequence[str],
    out_dir: Path,
    run_id: str,
    deadline: datetime,
    generated_at: datetime,
) -> DailyReport:
    """Write ``settlement_report.md`` and ``recon_breaks.csv`` for one business date."""
    summaries = fetch_summaries(conn, business_date, business_date)
    breaks = fetch_breaks(conn, business_date)
    markdown_path = out_dir / "settlement_report.md"
    csv_path = out_dir / "recon_breaks.csv"
    write_breaks_csv(breaks, csv_path)
    _write_text(
        markdown_path,
        render_daily_markdown(
            business_date=business_date,
            summaries=summaries,
            breaks=breaks,
            expected_schemes=expected_schemes,
            run_id=run_id,
            deadline=deadline,
            generated_at=generated_at,
        ),
    )
    reported = {s.scheme for s in summaries}
    return DailyReport(
        business_date=business_date,
        markdown_path=markdown_path,
        breaks_csv_path=csv_path,
        scheme_transactions=sum(s.scheme_count for s in summaries),
        total_breaks=len(breaks),
        net_settlement_minor=sum(s.net_settlement_minor for s in summaries),
        missing_schemes=tuple(s for s in expected_schemes if s not in reported),
        late=generated_at > deadline,
        deadline=deadline,
    )


# --- weekly -----------------------------------------------------------------------------------


def week_bounds(day: date) -> tuple[date, date]:
    """ISO week (Monday..Sunday) that contains ``day``."""
    monday = day - timedelta(days=day.weekday())
    return monday, monday + timedelta(days=6)


@dataclass(frozen=True)
class WeeklyReport:
    week_start: date
    week_end: date
    markdown_path: Path
    days_reconciled: tuple[date, ...]
    missing_days: tuple[date, ...]
    total_breaks: int
    net_settlement_minor: int

    @property
    def is_final(self) -> bool:
        return not self.missing_days

    def to_dict(self) -> dict[str, Any]:
        return {
            "week_start": self.week_start.isoformat(),
            "week_end": self.week_end.isoformat(),
            "markdown_path": str(self.markdown_path),
            "days_reconciled": [d.isoformat() for d in self.days_reconciled],
            "missing_days": [d.isoformat() for d in self.missing_days],
            "total_breaks": self.total_breaks,
            "net_settlement_minor": self.net_settlement_minor,
            "is_final": self.is_final,
        }


def render_weekly_markdown(
    *, week_start: date, summaries: Sequence[SchemeSummary], generated_at: datetime
) -> str:
    week_end = week_start + timedelta(days=6)
    days = sorted({s.business_date for s in summaries})
    missing = [week_start + timedelta(days=i) for i in range(7) if week_start + timedelta(days=i) not in days]
    iso = week_start.isocalendar()
    waiting = ", ".join(d.isoformat() for d in missing)
    state = (
        "FINAL (7 of 7 days reconciled)"
        if not missing
        else f"PARTIAL ({len(days)} of 7 days reconciled; waiting for {waiting})"
    )
    lines = [
        f"# Acme Payments: weekly settlement report {iso.year}-W{iso.week:02d}",
        "",
        f"- Week: {week_start.isoformat()} to {week_end.isoformat()}",
        f"- Status: **{state}**",
        f"- Generated: {generated_at:%Y-%m-%d %H:%M:%S} UTC",
        "",
        "## By scheme",
        "",
        f"| Scheme | Days | Scheme txns | Matched | Breaks | Net settlement ({CURRENCY}) |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    by_scheme: dict[str, list[SchemeSummary]] = defaultdict(list)
    for s in summaries:
        by_scheme[s.scheme].append(s)
    for scheme in sorted(by_scheme):
        rows = by_scheme[scheme]
        lines.append(
            f"| {scheme} | {len(rows)} | {sum(r.scheme_count for r in rows):,} "
            f"| {sum(r.matched_count for r in rows):,} | {sum(r.break_count for r in rows)} "
            f"| {format_amount(sum(r.net_settlement_minor for r in rows))} |"
        )
    lines += [
        "",
        "## By day",
        "",
        f"| Business date | Schemes | Scheme txns | Breaks | Net settlement ({CURRENCY}) |",
        "|---|---:|---:|---:|---:|",
    ]
    for day in days:
        rows = [s for s in summaries if s.business_date == day]
        net = format_amount(sum(r.net_settlement_minor for r in rows))
        lines.append(
            f"| {day.isoformat()} | {len(rows)} | {sum(r.scheme_count for r in rows):,} "
            f"| {sum(r.break_count for r in rows)} | {net} |"
        )
    breaks_by_type = {t: 0 for t in BREAK_TYPES}
    for s in summaries:
        breaks_by_type["MISSING_IN_SCHEME"] += s.missing_in_scheme_count
        breaks_by_type["MISSING_IN_LEDGER"] += s.missing_in_ledger_count
        breaks_by_type["AMOUNT_MISMATCH"] += s.amount_mismatch_count
        breaks_by_type["ATTRIBUTE_MISMATCH"] += s.attribute_mismatch_count
    lines += ["", "## Breaks by type", ""]
    lines += [f"- {name}: {count}" for name, count in breaks_by_type.items()]
    return "\n".join(lines) + "\n"


def build_weekly_report(
    conn: Connection, *, any_day: date, out_dir: Path, generated_at: datetime
) -> WeeklyReport:
    """Write ``weekly_report.md`` for the ISO week that contains ``any_day``."""
    week_start, week_end = week_bounds(any_day)
    summaries = fetch_summaries(conn, week_start, week_end)
    path = out_dir / "weekly_report.md"
    _write_text(
        path, render_weekly_markdown(week_start=week_start, summaries=summaries, generated_at=generated_at)
    )
    days = tuple(sorted({s.business_date for s in summaries}))
    missing = tuple(
        week_start + timedelta(days=i) for i in range(7) if week_start + timedelta(days=i) not in days
    )
    return WeeklyReport(
        week_start=week_start,
        week_end=week_end,
        markdown_path=path,
        days_reconciled=days,
        missing_days=missing,
        total_breaks=sum(s.break_count for s in summaries),
        net_settlement_minor=sum(s.net_settlement_minor for s in summaries),
    )
