"""The scheme settlement file format: pipe-delimited header, detail records and trailer.

Example ``NOVA_20261210.dat``::

    H|NOVA|20261210|20261211T031502Z|ACMEPAY|1
    D|NOVA-20261210-000001|tok_3f9c0a6e1d2b4c5f|M10442|PURCHASE|12550|USD|2026-12-10T08:15:02Z
    T|1|12550

* ``H``: scheme, business date, file creation time (UTC), receiver, format version.
* ``D``: transaction id, card token (never a card number), merchant, type, amount in minor
  units (cents), currency, transaction time (UTC).
* ``T``: number of detail records and the sum of their amounts (control totals).

Each data file comes with a sidecar ``NOVA_20261210.dat.sha256`` in ``sha256sum`` format. The
scheme writes the sidecar last, so its presence means the data file is complete (a trigger file).
"""

from __future__ import annotations

import csv
import re
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path

SEP = "|"
RECEIVER = "ACMEPAY"
FORMAT_VERSION = "1"
TXN_TYPES: frozenset[str] = frozenset({"PURCHASE", "REFUND"})

_SCHEME_RE = re.compile(r"^[A-Z]{3,10}$")
_CURRENCY_RE = re.compile(r"^[A-Z]{3}$")
_DIGITS_RE = re.compile(r"^[0-9]+$")
_TOKEN_RE = re.compile(r"^tok_[0-9a-f]{16}$")
_TS_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
_CREATED_FORMAT = "%Y%m%dT%H%M%SZ"

# Column order of the normalized CSV written by the parse step and loaded with COPY.
LOAD_CSV_COLUMNS: tuple[str, ...] = (
    "txn_id",
    "card_token",
    "merchant_id",
    "txn_type",
    "amount_minor",
    "currency",
    "txn_ts",
)


class RecordError(ValueError):
    """One line of a settlement file does not follow the format."""

    def __init__(self, line_no: int, message: str) -> None:
        self.line_no = line_no
        super().__init__(f"line {line_no}: {message}")


@dataclass(frozen=True, slots=True)
class Header:
    scheme: str
    business_date: date
    created_at: datetime
    receiver: str = RECEIVER
    version: str = FORMAT_VERSION


@dataclass(frozen=True, slots=True)
class Detail:
    txn_id: str
    card_token: str
    merchant_id: str
    txn_type: str
    amount_minor: int
    currency: str
    txn_ts: datetime


@dataclass(frozen=True, slots=True)
class Trailer:
    record_count: int
    total_amount_minor: int


@dataclass(frozen=True, slots=True)
class SettlementFile:
    header: Header
    details: tuple[Detail, ...]
    trailer: Trailer


def data_file_name(scheme: str, business_date: date) -> str:
    return f"{scheme}_{business_date:%Y%m%d}.dat"


def checksum_file_name(scheme: str, business_date: date) -> str:
    return f"{data_file_name(scheme, business_date)}.sha256"


# --- parsing ----------------------------------------------------------------------------------


def _fields(line: str, line_no: int, record_type: str, expected: int) -> list[str]:
    if not line.strip():
        raise RecordError(line_no, "empty line")
    fields = line.split(SEP)
    if fields[0] != record_type:
        raise RecordError(line_no, f"expected record type {record_type!r}, got {fields[0]!r}")
    if len(fields) != expected:
        raise RecordError(line_no, f"{record_type} record needs {expected} fields, got {len(fields)}")
    return fields


def _parse_amount(value: str, line_no: int, what: str) -> int:
    if not _DIGITS_RE.match(value):
        raise RecordError(line_no, f"{what} must be a whole number of minor units, got {value!r}")
    return int(value)


def parse_header(line: str, line_no: int = 1) -> Header:
    _, scheme, business_date, created_at, receiver, version = _fields(line, line_no, "H", 6)
    if not _SCHEME_RE.match(scheme):
        raise RecordError(line_no, f"invalid scheme code {scheme!r}")
    try:
        parsed_date = datetime.strptime(business_date, "%Y%m%d").date()
    except ValueError:
        raise RecordError(line_no, f"invalid business date {business_date!r}") from None
    try:
        parsed_created = datetime.strptime(created_at, _CREATED_FORMAT).replace(tzinfo=UTC)
    except ValueError:
        raise RecordError(line_no, f"invalid creation time {created_at!r}") from None
    if receiver != RECEIVER:
        raise RecordError(line_no, f"file is addressed to {receiver!r}, not {RECEIVER!r}")
    if version != FORMAT_VERSION:
        raise RecordError(line_no, f"unsupported format version {version!r}")
    return Header(scheme, parsed_date, parsed_created, receiver, version)


def parse_detail(line: str, line_no: int) -> Detail:
    _, txn_id, card_token, merchant_id, txn_type, amount, currency, txn_ts = _fields(line, line_no, "D", 8)
    if not txn_id:
        raise RecordError(line_no, "missing transaction id")
    if not _TOKEN_RE.match(card_token):
        raise RecordError(line_no, "card token must look like tok_<16 hex chars>")
    if not merchant_id:
        raise RecordError(line_no, "missing merchant id")
    if txn_type not in TXN_TYPES:
        raise RecordError(line_no, f"unknown transaction type {txn_type!r}")
    amount_minor = _parse_amount(amount, line_no, "amount")
    if amount_minor == 0:
        raise RecordError(line_no, "amount must be greater than zero")
    if not _CURRENCY_RE.match(currency):
        raise RecordError(line_no, f"invalid currency {currency!r}")
    try:
        parsed_ts = datetime.strptime(txn_ts, _TS_FORMAT).replace(tzinfo=UTC)
    except ValueError:
        raise RecordError(line_no, f"invalid transaction time {txn_ts!r}") from None
    return Detail(txn_id, card_token, merchant_id, txn_type, amount_minor, currency, parsed_ts)


def parse_trailer(line: str, line_no: int) -> Trailer:
    _, count, total = _fields(line, line_no, "T", 3)
    return Trailer(
        record_count=_parse_amount(count, line_no, "record count"),
        total_amount_minor=_parse_amount(total, line_no, "total amount"),
    )


# --- writing ----------------------------------------------------------------------------------


def format_header(header: Header) -> str:
    return SEP.join(
        (
            "H",
            header.scheme,
            f"{header.business_date:%Y%m%d}",
            header.created_at.astimezone(UTC).strftime(_CREATED_FORMAT),
            header.receiver,
            header.version,
        )
    )


def format_detail(detail: Detail) -> str:
    return SEP.join(
        (
            "D",
            detail.txn_id,
            detail.card_token,
            detail.merchant_id,
            detail.txn_type,
            str(detail.amount_minor),
            detail.currency,
            detail.txn_ts.astimezone(UTC).strftime(_TS_FORMAT),
        )
    )


def format_trailer(trailer: Trailer) -> str:
    return SEP.join(("T", str(trailer.record_count), str(trailer.total_amount_minor)))


def compute_trailer(details: Iterable[Detail]) -> Trailer:
    items = list(details)
    return Trailer(record_count=len(items), total_amount_minor=sum(d.amount_minor for d in items))


def render_file(header: Header, details: Iterable[Detail], trailer: Trailer | None = None) -> bytes:
    """Serialize a settlement file. The trailer is computed from the details unless given."""
    items = list(details)
    footer = trailer if trailer is not None else compute_trailer(items)
    lines = [format_header(header), *(format_detail(d) for d in items), format_trailer(footer)]
    return ("\n".join(lines) + "\n").encode("utf-8")


def write_load_csv(details: Iterable[Detail], path: Path) -> int:
    """Write details as the normalized CSV that the load step COPYs into Postgres."""
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = 0
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(LOAD_CSV_COLUMNS)
        for d in details:
            writer.writerow(
                (
                    d.txn_id,
                    d.card_token,
                    d.merchant_id,
                    d.txn_type,
                    d.amount_minor,
                    d.currency,
                    d.txn_ts.astimezone(UTC).isoformat(),
                )
            )
            rows += 1
    tmp.replace(path)  # atomic: a rerun never leaves a half-written file behind
    return rows
