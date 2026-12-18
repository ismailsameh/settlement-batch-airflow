from __future__ import annotations

from datetime import date

import pytest

from acme_settlement.errors import DataQualityError
from acme_settlement.simulator import Outcome, SchemeDay, render_scheme_file
from acme_settlement.validation import (
    FileCheck,
    parse_checksum_file,
    parse_settlement_file,
    raise_for_problems,
    sha256_hex,
    validate_settlement_file,
)

BUSINESS_DATE = date(2026, 12, 10)


def sidecar(data: bytes, name: str = "NOVA_20261210.dat") -> str:
    return f"{sha256_hex(data)}  {name}\n"


def check(
    data: bytes, checksum: str | None = None, *, scheme: str = "NOVA", business_date: date = BUSINESS_DATE
) -> FileCheck:
    return validate_settlement_file(
        scheme=scheme,
        business_date=business_date,
        data=data,
        checksum_text=sidecar(data) if checksum is None else checksum,
    )


def test_good_file_passes_with_control_totals(scheme_day: SchemeDay) -> None:
    data, checksum = render_scheme_file(scheme_day, Outcome.ON_TIME)
    result = check(data, checksum)
    assert result.ok, result.problems
    assert result.record_count == len(scheme_day.details)
    assert result.total_amount_minor == sum(d.amount_minor for d in scheme_day.details)
    assert result.sha256 == sha256_hex(data)
    assert result.size_bytes == len(data)


def test_bad_trailer_count_is_reported(scheme_day: SchemeDay) -> None:
    data, checksum = render_scheme_file(scheme_day, Outcome.BAD_TRAILER)
    result = check(data, checksum)
    count = len(scheme_day.details)
    assert result.problems == (f"NOVA_20261210.dat: trailer says {count + 1} records, file has {count}",)


def test_bad_trailer_total_is_reported(scheme_day: SchemeDay) -> None:
    data, _ = render_scheme_file(scheme_day, Outcome.ON_TIME)
    lines = data.decode().splitlines()
    count, total = lines[-1].split("|")[1:]
    lines[-1] = f"T|{count}|{int(total) + 1}"
    tampered = ("\n".join(lines) + "\n").encode()
    assert check(tampered).problems == (
        f"NOVA_20261210.dat: trailer total is {int(total) + 1}, records add up to {total}",
    )


def test_checksum_mismatch_is_reported(scheme_day: SchemeDay) -> None:
    data, checksum = render_scheme_file(scheme_day, Outcome.BAD_CHECKSUM)
    result = check(data, checksum)
    assert len(result.problems) == 1
    assert "checksum mismatch" in result.problems[0]


def test_unreadable_sidecar_is_reported(scheme_day: SchemeDay) -> None:
    data, _ = render_scheme_file(scheme_day, Outcome.ON_TIME)
    result = check(data, "not-a-digest  NOVA_20261210.dat")
    assert result.problems == (
        "NOVA_20261210.dat: unreadable checksum file (not a SHA-256 digest: 'not-a-digest')",
    )


def test_file_for_the_wrong_scheme_or_day_is_rejected(scheme_day: SchemeDay) -> None:
    data, _ = render_scheme_file(scheme_day, Outcome.ON_TIME)
    problems = check(data, scheme="ORBIT", business_date=date(2026, 12, 11)).problems
    assert "ORBIT_20261211.dat: header scheme is 'NOVA', expected 'ORBIT'" in problems
    assert "ORBIT_20261211.dat: header business date is 2026-12-10, expected 2026-12-11" in problems


def test_truncated_file_without_trailer_is_rejected(scheme_day: SchemeDay) -> None:
    data, _ = render_scheme_file(scheme_day, Outcome.ON_TIME)
    truncated = ("\n".join(data.decode().splitlines()[:-1]) + "\n").encode()
    problems = check(truncated).problems
    assert any("trailer record is missing or invalid" in p for p in problems)


@pytest.mark.parametrize(
    ("data", "message"),
    [
        (b"", "file is empty"),
        (b"\xff\xfe\x00bad", "not valid UTF-8"),
        (b"H|NOVA\n", "trailer record is missing"),
    ],
)
def test_unusable_files(data: bytes, message: str) -> None:
    assert any(message in p for p in check(data).problems)


def test_duplicate_transaction_ids_are_rejected(scheme_day: SchemeDay) -> None:
    data, _ = render_scheme_file(scheme_day, Outcome.ON_TIME)
    lines = data.decode().splitlines()
    lines.insert(2, lines[1])  # same detail twice; fix the trailer so only the duplicate is wrong
    count, total = (int(x) for x in lines[-1].split("|")[1:])
    lines[-1] = f"T|{count + 1}|{total + int(lines[1].split('|')[5])}"
    problems = check(("\n".join(lines) + "\n").encode()).problems
    assert problems == (f"NOVA_20261210.dat: line 3: duplicate transaction id {lines[1].split('|')[1]}",)


def test_windows_line_endings_are_accepted(scheme_day: SchemeDay) -> None:
    data, _ = render_scheme_file(scheme_day, Outcome.ON_TIME)
    crlf = data.replace(b"\n", b"\r\n")
    assert check(crlf).ok  # checksum is computed over the raw bytes the scheme sent


def test_every_problem_is_collected_and_capped() -> None:
    lines = ["H|NOVA|20261210|20261211T031502Z|ACMEPAY|1"]
    lines += [f"D|bad-line-{i}" for i in range(30)]
    lines.append("T|0|0")
    result = validate_settlement_file(
        scheme="NOVA",
        business_date=BUSINESS_DATE,
        data=("\n".join(lines) + "\n").encode(),
        checksum_text="0" * 64,
        max_problems=5,
    )
    assert len(result.problems) == 6
    assert result.problems[-1] == "NOVA_20261210.dat: ... and 26 more problems"


def test_raise_for_problems_lists_every_failed_file(scheme_day: SchemeDay) -> None:
    good = check(*render_scheme_file(scheme_day, Outcome.ON_TIME))
    bad = check(*render_scheme_file(scheme_day, Outcome.BAD_TRAILER))
    raise_for_problems([good])  # nothing to raise
    with pytest.raises(DataQualityError) as excinfo:
        raise_for_problems([good, bad, bad])
    assert len(excinfo.value.problems) == 2


def test_parse_checksum_file_accepts_sha256sum_format() -> None:
    digest = "A" * 64
    assert parse_checksum_file(f"{digest} *NOVA_20261210.dat\n") == "a" * 64
    with pytest.raises(ValueError, match="empty"):
        parse_checksum_file("   ")


def test_parse_settlement_file_is_strict(scheme_day: SchemeDay) -> None:
    data, _ = render_scheme_file(scheme_day, Outcome.ON_TIME)
    parsed = parse_settlement_file(data)
    assert parsed.details == scheme_day.details
    with pytest.raises(DataQualityError, match="cannot parse file"):
        parse_settlement_file(data.replace(b"PURCHASE", b"PURCHAS", 1))
