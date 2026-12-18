"""Reconciliation: Acme's ledger against the scheme files, in SQL.

The matching rules live in the SQL function ``settlement.recon_status`` (see ``sql/schema.sql``).
This module runs it for one business date and stores the breaks and per-scheme control totals.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import date
from typing import Any

from psycopg.rows import dict_row

from acme_settlement.db import Connection, read_sql

BREAK_TYPES: tuple[str, ...] = (
    "MISSING_IN_SCHEME",
    "MISSING_IN_LEDGER",
    "AMOUNT_MISMATCH",
    "ATTRIBUTE_MISMATCH",
)


@dataclass(frozen=True)
class SchemeSummary:
    business_date: date
    scheme: str
    ledger_count: int
    ledger_amount_minor: int
    scheme_count: int
    scheme_amount_minor: int
    matched_count: int
    matched_amount_minor: int
    missing_in_scheme_count: int
    missing_in_ledger_count: int
    amount_mismatch_count: int
    attribute_mismatch_count: int
    net_settlement_minor: int

    @property
    def break_count(self) -> int:
        return (
            self.missing_in_scheme_count
            + self.missing_in_ledger_count
            + self.amount_mismatch_count
            + self.attribute_mismatch_count
        )

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["business_date"] = self.business_date.isoformat()
        data["break_count"] = self.break_count
        return data


_SUMMARY_QUERY = (
    "SELECT business_date, scheme, ledger_count, ledger_amount_minor, scheme_count, scheme_amount_minor,"
    " matched_count, matched_amount_minor, missing_in_scheme_count, missing_in_ledger_count,"
    " amount_mismatch_count, attribute_mismatch_count, net_settlement_minor"
    " FROM settlement.recon_summary"
    " WHERE business_date BETWEEN %s AND %s ORDER BY business_date, scheme"
)


def reconcile(conn: Connection, business_date: date) -> list[SchemeSummary]:
    """Recompute breaks and control totals for one business date (idempotent)."""
    params = {"business_date": business_date}
    with conn.transaction():
        conn.execute("DELETE FROM settlement.recon_breaks WHERE business_date = %(business_date)s", params)
        conn.execute("DELETE FROM settlement.recon_summary WHERE business_date = %(business_date)s", params)
        conn.execute(read_sql("recon_breaks.sql").encode(), params)
        conn.execute(read_sql("recon_summary.sql").encode(), params)
    return fetch_summaries(conn, business_date, business_date)


def fetch_summaries(conn: Connection, first_day: date, last_day: date) -> list[SchemeSummary]:
    """Stored control totals for a date range, ordered by date then scheme."""
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(_SUMMARY_QUERY, (first_day, last_day))
        return [SchemeSummary(**row) for row in cur.fetchall()]


@dataclass(frozen=True)
class Break:
    scheme: str
    txn_id: str
    break_type: str
    ledger_amount_minor: int | None
    scheme_amount_minor: int | None


def fetch_breaks(conn: Connection, business_date: date) -> list[Break]:
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            "SELECT scheme, txn_id, break_type, ledger_amount_minor, scheme_amount_minor "
            "FROM settlement.recon_breaks WHERE business_date = %s ORDER BY scheme, break_type, txn_id",
            (business_date,),
        )
        return [Break(**row) for row in cur.fetchall()]
