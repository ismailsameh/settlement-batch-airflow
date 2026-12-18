from __future__ import annotations

import csv
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from acme_settlement.fileformat import (
    LOAD_CSV_COLUMNS,
    Detail,
    Header,
    RecordError,
    Trailer,
    checksum_file_name,
    compute_trailer,
    data_file_name,
    format_detail,
    format_header,
    format_trailer,
    parse_detail,
    parse_header,
    parse_trailer,
    render_file,
    write_load_csv,
)

HEADER = "H|NOVA|20261210|20261211T031502Z|ACMEPAY|1"
DETAIL = "D|NOVA-20261210-000001|tok_3f9c0a6e1d2b4c5f|M10442|PURCHASE|12550|USD|2026-12-10T08:15:02Z"


def test_file_names_carry_scheme_and_business_date() -> None:
    assert data_file_name("NOVA", date(2026, 12, 10)) == "NOVA_20261210.dat"
    assert checksum_file_name("NOVA", date(2026, 12, 10)) == "NOVA_20261210.dat.sha256"


def test_header_round_trip() -> None:
    header = parse_header(HEADER)
    assert header == Header("NOVA", date(2026, 12, 10), datetime(2026, 12, 11, 3, 15, 2, tzinfo=UTC))
    assert format_header(header) == HEADER


def test_detail_round_trip() -> None:
    detail = parse_detail(DETAIL, 2)
    assert detail.amount_minor == 12550
    assert detail.txn_ts == datetime(2026, 12, 10, 8, 15, 2, tzinfo=UTC)
    assert format_detail(detail) == DETAIL


def test_trailer_round_trip() -> None:
    trailer = parse_trailer("T|2|30000", 4)
    assert trailer == Trailer(2, 30000)
    assert format_trailer(trailer) == "T|2|30000"


@pytest.mark.parametrize(
    ("line", "message"),
    [
        ("", "empty line"),
        ("X|NOVA-1|tok_3f9c0a6e1d2b4c5f|M1|PURCHASE|1|USD|2026-12-10T08:15:02Z", "expected record type 'D'"),
        ("D|NOVA-1|tok_3f9c0a6e1d2b4c5f|M1|PURCHASE|1|USD", "needs 8 fields"),
        ("D||tok_3f9c0a6e1d2b4c5f|M1|PURCHASE|1|USD|2026-12-10T08:15:02Z", "missing transaction id"),
        ("D|NOVA-1|0000000000000000|M1|PURCHASE|1|USD|2026-12-10T08:15:02Z", "card token"),  # PAN-shaped
        ("D|NOVA-1|tok_3f9c0a6e1d2b4c5f||PURCHASE|1|USD|2026-12-10T08:15:02Z", "missing merchant"),
        ("D|NOVA-1|tok_3f9c0a6e1d2b4c5f|M1|CASHBACK|1|USD|2026-12-10T08:15:02Z", "unknown transaction type"),
        ("D|NOVA-1|tok_3f9c0a6e1d2b4c5f|M1|PURCHASE|12.50|USD|2026-12-10T08:15:02Z", "whole number"),
        ("D|NOVA-1|tok_3f9c0a6e1d2b4c5f|M1|PURCHASE|-100|USD|2026-12-10T08:15:02Z", "whole number"),
        ("D|NOVA-1|tok_3f9c0a6e1d2b4c5f|M1|PURCHASE|0|USD|2026-12-10T08:15:02Z", "greater than zero"),
        ("D|NOVA-1|tok_3f9c0a6e1d2b4c5f|M1|PURCHASE|1|usd|2026-12-10T08:15:02Z", "invalid currency"),
        ("D|NOVA-1|tok_3f9c0a6e1d2b4c5f|M1|PURCHASE|1|USD|10/12/2026 08:15", "invalid transaction time"),
    ],
)
def test_detail_errors_name_the_problem_and_line(line: str, message: str) -> None:
    with pytest.raises(RecordError, match=message) as excinfo:
        parse_detail(line, 7)
    assert excinfo.value.line_no == 7
    assert str(excinfo.value).startswith("line 7:")


@pytest.mark.parametrize(
    ("line", "message"),
    [
        ("H|nova|20261210|20261211T031502Z|ACMEPAY|1", "invalid scheme code"),
        ("H|NOVA|20261310|20261211T031502Z|ACMEPAY|1", "invalid business date"),
        ("H|NOVA|20261210|2026-12-11 03:15|ACMEPAY|1", "invalid creation time"),
        ("H|NOVA|20261210|20261211T031502Z|OTHERCO|1", "addressed to 'OTHERCO'"),
        ("H|NOVA|20261210|20261211T031502Z|ACMEPAY|2", "unsupported format version"),
    ],
)
def test_header_errors(line: str, message: str) -> None:
    with pytest.raises(RecordError, match=message):
        parse_header(line)


def test_trailer_rejects_non_numeric_counts() -> None:
    with pytest.raises(RecordError, match="record count"):
        parse_trailer("T|two|30000", 4)


def test_render_file_computes_trailer_and_ends_with_newline() -> None:
    header = parse_header(HEADER)
    details = [parse_detail(DETAIL, 2), parse_detail(DETAIL.replace("000001", "000002"), 3)]
    data = render_file(header, details)
    lines = data.decode().splitlines()
    assert data.endswith(b"\n")
    assert lines[0] == HEADER
    assert lines[-1] == "T|2|25100"
    assert compute_trailer(details) == Trailer(2, 25100)


def test_render_file_keeps_an_explicit_trailer() -> None:
    data = render_file(parse_header(HEADER), [parse_detail(DETAIL, 2)], Trailer(5, 1))
    assert data.decode().splitlines()[-1] == "T|5|1"


def test_write_load_csv_is_normalized_and_atomic(tmp_path: Path) -> None:
    detail: Detail = parse_detail(DETAIL, 2)
    out = tmp_path / "business_date=2026-12-10" / "NOVA_20261210.csv"
    assert write_load_csv([detail, detail], out) == 2
    with out.open(newline="") as handle:
        rows = list(csv.reader(handle))
    assert tuple(rows[0]) == LOAD_CSV_COLUMNS
    assert rows[1] == [
        "NOVA-20261210-000001",
        "tok_3f9c0a6e1d2b4c5f",
        "M10442",
        "PURCHASE",
        "12550",
        "USD",
        "2026-12-10T08:15:02+00:00",
    ]
    assert not list(tmp_path.rglob("*.tmp"))
