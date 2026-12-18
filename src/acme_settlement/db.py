"""Postgres access for the settlement warehouse (psycopg 3).

Every write is idempotent for its business date: it deletes that day's rows and writes them again
inside one transaction, so a rerun (Control-M "rerun", Airflow "clear") gives the same result.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, datetime
from importlib import resources
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql

Connection = psycopg.Connection[Any]

_SCHEMA_LOCK = "acme_settlement.schema"
_PARTITION_LOCK = "acme_settlement.scheme_transactions.partitions"


def read_sql(name: str) -> str:
    """Read a statement shipped in ``acme_settlement/sql``."""
    return resources.files("acme_settlement").joinpath("sql", name).read_text(encoding="utf-8")


def ensure_schema(conn: Connection) -> None:
    """Create schemas, tables and the matching function if they do not exist yet."""
    with conn.transaction():
        # Serialize DDL: the simulator and the batch may both run this at the same moment.
        conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (_SCHEMA_LOCK,))
        conn.execute(read_sql("schema.sql").encode())  # no parameters: multi-statement script


def partition_name(business_date: date) -> str:
    return f"scheme_transactions_{business_date:%Y%m%d}"


def ensure_partition(conn: Connection, business_date: date) -> str:
    """Create the business date's partition of settlement.scheme_transactions if missing."""
    name = partition_name(business_date)
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (_PARTITION_LOCK,))
        conn.execute(
            sql.SQL(
                "CREATE TABLE IF NOT EXISTS settlement.{} "
                "PARTITION OF settlement.scheme_transactions FOR VALUES IN ({})"
            ).format(sql.Identifier(name), sql.Literal(business_date))
        )
    return f"settlement.{name}"


@dataclass(frozen=True)
class LoadResult:
    scheme: str
    business_date: date
    rows_loaded: int
    rows_replaced: int


def load_scheme_csv(
    conn: Connection,
    *,
    business_date: date,
    scheme: str,
    csv_path: Path,
    file_name: str,
    sha256: str,
    record_count: int,
    total_amount_minor: int,
) -> LoadResult:
    """Replace one scheme's transactions for one business date with the rows in ``csv_path``.

    COPY into a temporary table, then DELETE + INSERT ... SELECT in the same transaction, and
    record which file version was loaded. Readers never see a half-loaded day.
    """
    with conn.transaction():
        conn.execute(
            "CREATE TEMP TABLE load_buffer ("
            " txn_id text, card_token text, merchant_id text, txn_type text,"
            " amount_minor bigint, currency text, txn_ts timestamptz"
            ") ON COMMIT DROP"
        )
        with (
            conn.cursor() as cur,
            cur.copy("COPY load_buffer FROM STDIN WITH (FORMAT csv, HEADER true)") as copy,
            csv_path.open("rb") as handle,
        ):
            while chunk := handle.read(1 << 16):
                copy.write(chunk)
        replaced = conn.execute(
            "DELETE FROM settlement.scheme_transactions WHERE business_date = %s AND scheme = %s",
            (business_date, scheme),
        ).rowcount
        loaded = conn.execute(
            """
            INSERT INTO settlement.scheme_transactions (
                business_date, scheme, txn_id, card_token, merchant_id, txn_type,
                amount_minor, currency, txn_ts, source_file, source_sha256
            )
            SELECT %(business_date)s, %(scheme)s, txn_id, card_token, merchant_id, txn_type,
                   amount_minor, currency, txn_ts, %(file_name)s, %(sha256)s
            FROM load_buffer
            """,
            {"business_date": business_date, "scheme": scheme, "file_name": file_name, "sha256": sha256},
        ).rowcount
        conn.execute(
            """
            INSERT INTO settlement.file_receipts (
                business_date, scheme, file_name, sha256, record_count, total_amount_minor, loaded_rows
            ) VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (business_date, scheme) DO UPDATE SET
                file_name = EXCLUDED.file_name,
                sha256 = EXCLUDED.sha256,
                record_count = EXCLUDED.record_count,
                total_amount_minor = EXCLUDED.total_amount_minor,
                loaded_rows = EXCLUDED.loaded_rows,
                loaded_at = now()
            """,
            (business_date, scheme, file_name, sha256, record_count, total_amount_minor, loaded),
        )
    return LoadResult(scheme, business_date, rows_loaded=loaded, rows_replaced=replaced)


@dataclass(frozen=True, slots=True)
class LedgerRow:
    """One transaction in Acme's internal ledger (the system of record)."""

    business_date: date
    scheme: str
    txn_id: str
    merchant_id: str
    txn_type: str
    amount_minor: int
    currency: str
    txn_ts: datetime


def replace_ledger(conn: Connection, business_date: date, scheme: str, rows: Iterable[LedgerRow]) -> int:
    """Replace the ledger rows of one scheme and business date (used by the simulator)."""
    count = 0
    with conn.transaction():
        conn.execute(
            "DELETE FROM core.ledger_transactions WHERE business_date = %s AND scheme = %s",
            (business_date, scheme),
        )
        with (
            conn.cursor() as cur,
            cur.copy(
                "COPY core.ledger_transactions (business_date, scheme, txn_id, merchant_id, txn_type,"
                " amount_minor, currency, txn_ts) FROM STDIN"
            ) as copy,
        ):
            for row in rows:
                copy.write_row(
                    (
                        row.business_date,
                        row.scheme,
                        row.txn_id,
                        row.merchant_id,
                        row.txn_type,
                        row.amount_minor,
                        row.currency,
                        row.txn_ts,
                    )
                )
                count += 1
    return count
