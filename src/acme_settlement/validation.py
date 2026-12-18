"""Checks a scheme file before anything is loaded: checksum, header, every record, trailer.

Validation collects every problem it finds instead of stopping at the first one, so the alert
email tells operations everything they need to ask the scheme to fix in one go.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Iterable
from dataclasses import asdict, dataclass
from datetime import date
from typing import Any

from acme_settlement.errors import DataQualityError
from acme_settlement.fileformat import (
    Detail,
    Header,
    RecordError,
    SettlementFile,
    Trailer,
    data_file_name,
    parse_detail,
    parse_header,
    parse_trailer,
)

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


@dataclass(frozen=True)
class FileCheck:
    """Result of validating one scheme file."""

    scheme: str
    business_date: date
    file_name: str
    size_bytes: int
    sha256: str  # digest of the bytes we actually received
    record_count: int  # detail records found in the file
    total_amount_minor: int  # sum of their amounts
    problems: tuple[str, ...]

    @property
    def ok(self) -> bool:
        return not self.problems

    def to_dict(self) -> dict[str, Any]:
        """JSON-friendly form (used as XCom)."""
        data = asdict(self)
        data["business_date"] = self.business_date.isoformat()
        data["problems"] = list(self.problems)
        return data


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def parse_checksum_file(text: str) -> str:
    """Return the digest from a ``sha256sum``-style line: ``<64 hex chars>  <file name>``."""
    parts = text.strip().split()
    if not parts:
        raise ValueError("checksum file is empty")
    digest = parts[0].lower()
    if not _SHA256_RE.match(digest):
        raise ValueError(f"not a SHA-256 digest: {parts[0][:20]!r}")
    return digest


def validate_settlement_file(
    *,
    scheme: str,
    business_date: date,
    data: bytes,
    checksum_text: str,
    max_problems: int = 20,
) -> FileCheck:
    """Validate one received file against its sidecar checksum and its own trailer."""
    file_name = data_file_name(scheme, business_date)
    problems: list[str] = []
    digest = sha256_hex(data)
    count = 0
    total = 0

    def report(message: str) -> None:
        problems.append(f"{file_name}: {message}")

    def result() -> FileCheck:
        shown = problems[:max_problems]
        if len(problems) > max_problems:
            shown.append(f"{file_name}: ... and {len(problems) - max_problems} more problems")
        return FileCheck(scheme, business_date, file_name, len(data), digest, count, total, tuple(shown))

    try:
        expected = parse_checksum_file(checksum_text)
    except ValueError as exc:
        report(f"unreadable checksum file ({exc})")
    else:
        if expected != digest:
            report(f"checksum mismatch: sidecar says {expected[:12]}..., file is {digest[:12]}...")

    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as exc:
        report(f"not valid UTF-8 ({exc.reason} at byte {exc.start})")
        return result()

    lines = text.splitlines()
    if not lines:
        report("file is empty")
        return result()

    try:
        header = parse_header(lines[0], 1)
    except RecordError as exc:
        report(str(exc))
    else:
        if header.scheme != scheme:
            report(f"header scheme is {header.scheme!r}, expected {scheme!r}")
        if header.business_date != business_date:
            report(f"header business date is {header.business_date}, expected {business_date}")

    trailer: Trailer | None = None
    if len(lines) < 2:
        report("trailer record is missing")
    else:
        try:
            trailer = parse_trailer(lines[-1], len(lines))
        except RecordError as exc:
            report(f"trailer record is missing or invalid ({exc})")

    seen: set[str] = set()
    for line_no, line in enumerate(lines[1:-1], start=2):
        try:
            detail = parse_detail(line, line_no)
        except RecordError as exc:
            report(str(exc))
            continue
        count += 1
        total += detail.amount_minor
        if detail.txn_id in seen:
            report(f"line {line_no}: duplicate transaction id {detail.txn_id}")
        seen.add(detail.txn_id)

    if trailer is not None:
        if trailer.record_count != count:
            report(f"trailer says {trailer.record_count} records, file has {count}")
        if trailer.total_amount_minor != total:
            report(f"trailer total is {trailer.total_amount_minor}, records add up to {total}")

    return result()


def raise_for_problems(checks: Iterable[FileCheck]) -> None:
    """Raise one DataQualityError that lists the problems of every failed file."""
    problems = [problem for check in checks for problem in check.problems]
    if problems:
        raise DataQualityError(problems)


def parse_settlement_file(data: bytes) -> SettlementFile:
    """Strictly parse a file that already passed validation (any error is a DataQualityError)."""
    try:
        lines = data.decode("utf-8").splitlines()
        if len(lines) < 2:
            raise RecordError(len(lines), "file needs at least a header and a trailer")
        header: Header = parse_header(lines[0], 1)
        details: tuple[Detail, ...] = tuple(
            parse_detail(line, n) for n, line in enumerate(lines[1:-1], start=2)
        )
        trailer = parse_trailer(lines[-1], len(lines))
    except (RecordError, UnicodeDecodeError) as exc:
        raise DataQualityError([f"cannot parse file: {exc}"]) from exc
    return SettlementFile(header, details, trailer)
