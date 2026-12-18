"""Simulates the outside world: three card schemes dropping daily files, and Acme's own ledger.

    python -m acme_settlement.simulator --days 3 --seed 42 --scenario demo

For every business date and scheme it seeds Acme's ledger (``core.ledger_transactions``) and drops
``<SCHEME>_<YYYYMMDD>.dat`` plus its ``.sha256`` trigger file on the SFTP server. A file can be on
time, late, missing, or broken (bad trailer, bad checksum). The scheme's records also carry a few
deliberate breaks (missing, extra, wrong amount) so the reconciliation has something to find.

The same seed, date and scheme always give the same transactions and the same file bytes, so a
resent file matches the ledger and running the simulator twice is safe.
"""

from __future__ import annotations

import argparse
import contextlib
import io
import json
import os
import random
import stat
import sys
import threading
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, date, datetime, timedelta
from enum import StrEnum
from types import TracebackType

import paramiko
import psycopg

from acme_settlement.config import Settings
from acme_settlement.db import LedgerRow, ensure_schema, replace_ledger
from acme_settlement.fileformat import (
    Detail,
    Header,
    Trailer,
    checksum_file_name,
    compute_trailer,
    data_file_name,
    render_file,
)
from acme_settlement.validation import sha256_hex

CURRENCY = "USD"


class Outcome(StrEnum):
    ON_TIME = "on_time"
    LATE = "late"
    MISSING = "missing"
    BAD_TRAILER = "bad_trailer"
    BAD_CHECKSUM = "bad_checksum"


SCENARIOS: tuple[str, ...] = ("demo", "random", *(o.value for o in Outcome))

# Odds per scheme and day for --scenario random.
RANDOM_WEIGHTS: dict[Outcome, int] = {
    Outcome.ON_TIME: 70,
    Outcome.LATE: 12,
    Outcome.MISSING: 6,
    Outcome.BAD_TRAILER: 8,
    Outcome.BAD_CHECKSUM: 4,
}


@dataclass(frozen=True)
class ExpectedRecon:
    """Ground truth the reconciliation must find (the breaks the simulator planted)."""

    ledger_count: int
    scheme_count: int
    matched: int
    missing_in_scheme: int
    missing_in_ledger: int
    amount_mismatch: int


@dataclass(frozen=True)
class SchemeDay:
    scheme: str
    business_date: date
    created_at: datetime
    ledger: tuple[LedgerRow, ...]
    details: tuple[Detail, ...]
    expected: ExpectedRecon


def _rng(seed: int, business_date: date, scheme: str, purpose: str) -> random.Random:
    # String seeds are hashed with SHA-512 by `random`, so this is stable across runs and machines.
    return random.Random(f"{seed}:{business_date.isoformat()}:{scheme}:{purpose}")


def _amount(rng: random.Random) -> int:
    """Card amounts in cents: mostly small, a long tail of large ones (1.00 to 5,000.00)."""
    return max(100, min(500_000, int(rng.lognormvariate(8.3, 0.9))))


def generate_scheme_day(
    seed: int, business_date: date, scheme: str, *, min_txns: int = 300, max_txns: int = 600
) -> SchemeDay:
    """Ledger rows for one scheme and day, plus what the scheme will report (with planted breaks)."""
    rng = _rng(seed, business_date, scheme, "txns")
    count = rng.randint(min_txns, max_txns)
    day_start = datetime(business_date.year, business_date.month, business_date.day, tzinfo=UTC)
    ymd = f"{business_date:%Y%m%d}"

    ledger: list[LedgerRow] = []
    tokens: list[str] = []
    for i in range(count):
        ledger.append(
            LedgerRow(
                business_date=business_date,
                scheme=scheme,
                txn_id=f"{scheme}-{ymd}-{i + 1:06d}",
                merchant_id=f"M{rng.randint(10000, 10999)}",
                txn_type="REFUND" if rng.random() < 0.06 else "PURCHASE",
                amount_minor=_amount(rng),
                currency=CURRENCY,
                txn_ts=day_start + timedelta(seconds=rng.randrange(86_400)),
            )
        )
        tokens.append(f"tok_{rng.getrandbits(64):016x}")

    missing_in_scheme = rng.randint(0, 3)  # in the ledger, absent from the scheme file
    amount_mismatch = rng.randint(0, 3)  # scheme reports a different amount
    missing_in_ledger = rng.randint(0, 2)  # scheme reports a transaction Acme never saw
    picked = rng.sample(range(count), missing_in_scheme + amount_mismatch)
    dropped = set(picked[:missing_in_scheme])
    changed = set(picked[missing_in_scheme:])

    details: list[Detail] = []
    for i, row in enumerate(ledger):
        if i in dropped:
            continue
        amount = row.amount_minor
        if i in changed:
            delta = rng.randint(1, 250)
            amount = amount - delta if amount > delta and rng.random() < 0.5 else amount + delta
        details.append(
            Detail(row.txn_id, tokens[i], row.merchant_id, row.txn_type, amount, row.currency, row.txn_ts)
        )
    for j in range(missing_in_ledger):
        details.append(
            Detail(
                txn_id=f"{scheme}-{ymd}-X{j + 1:05d}",
                card_token=f"tok_{rng.getrandbits(64):016x}",
                merchant_id=f"M{rng.randint(10000, 10999)}",
                txn_type="PURCHASE",
                amount_minor=_amount(rng),
                currency=CURRENCY,
                txn_ts=day_start + timedelta(seconds=rng.randrange(86_400)),
            )
        )
    details.sort(key=lambda d: (d.txn_ts, d.txn_id))
    created_at = day_start + timedelta(
        days=1, hours=3, minutes=rng.randint(0, 30), seconds=rng.randint(0, 59)
    )
    expected = ExpectedRecon(
        ledger_count=count,
        scheme_count=len(details),
        matched=count - missing_in_scheme - amount_mismatch,
        missing_in_scheme=missing_in_scheme,
        missing_in_ledger=missing_in_ledger,
        amount_mismatch=amount_mismatch,
    )
    return SchemeDay(scheme, business_date, created_at, tuple(ledger), tuple(details), expected)


def render_scheme_file(day: SchemeDay, outcome: Outcome) -> tuple[bytes, str]:
    """Return (data file bytes, sidecar text) for a scheme day, broken on purpose if asked."""
    trailer = compute_trailer(day.details)
    if outcome is Outcome.BAD_TRAILER:
        # The scheme's trailer claims one record more than the file holds.
        trailer = Trailer(trailer.record_count + 1, trailer.total_amount_minor)
    data = render_file(Header(day.scheme, day.business_date, day.created_at), day.details, trailer)
    digest = sha256_hex(data)
    if outcome is Outcome.BAD_CHECKSUM:
        # The scheme hashed an earlier, truncated copy of the file.
        digest = sha256_hex(data[:-1])
    return data, f"{digest}  {data_file_name(day.scheme, day.business_date)}\n"


def plan_outcomes(
    scenario: str, dates: Iterable[date], schemes: Sequence[str], seed: int
) -> dict[tuple[date, str], Outcome]:
    """Decide what happens to each (business date, scheme) file.

    ``demo``: oldest day all on time; 2nd day the 2nd scheme is late; 3rd day the 3rd scheme has a
    bad trailer; later days on time. ``random``: weighted draw per file (see RANDOM_WEIGHTS).
    Any outcome name applies that outcome to every file.
    """
    if scenario not in SCENARIOS:
        raise ValueError(f"unknown scenario {scenario!r}; choose from {', '.join(SCENARIOS)}")
    plan: dict[tuple[date, str], Outcome] = {}
    for index, day in enumerate(sorted(set(dates))):
        for scheme in schemes:
            if scenario == "demo":
                outcome = Outcome.ON_TIME
                if index == 1 and scheme == schemes[1 % len(schemes)]:
                    outcome = Outcome.LATE
                elif index == 2 and scheme == schemes[2 % len(schemes)]:
                    outcome = Outcome.BAD_TRAILER
            elif scenario == "random":
                rng = _rng(seed, day, scheme, "outcome")
                outcome = rng.choices(list(RANDOM_WEIGHTS), weights=list(RANDOM_WEIGHTS.values()))[0]
            else:
                outcome = Outcome(scenario)
            plan[(day, scheme)] = outcome
    return plan


# --- SFTP drop zone ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SftpTarget:
    host: str
    port: int
    username: str
    password: str = field(repr=False)
    inbound_dir: str = "/inbound"

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None, prefix: str = "SIM_") -> SftpTarget:
        source = os.environ if env is None else env
        try:
            return cls(
                host=source[f"{prefix}SFTP_HOST"],
                port=int(source.get(f"{prefix}SFTP_PORT", "22")),
                username=source[f"{prefix}SFTP_USER"],
                password=source[f"{prefix}SFTP_PASSWORD"],
                inbound_dir=source.get(f"{prefix}INBOUND_DIR", "/inbound").rstrip("/") or "/",
            )
        except KeyError as exc:
            raise SystemExit(f"missing environment variable {exc.args[0]}") from None


class SftpDropZone:
    """Writes files the way a well-behaved scheme does: data first, trigger file last, atomically."""

    def __init__(self, target: SftpTarget) -> None:
        self.target = target
        self._ssh: paramiko.SSHClient | None = None
        self._sftp: paramiko.SFTPClient | None = None

    def __enter__(self) -> SftpDropZone:
        ssh = paramiko.SSHClient()
        # Local demo server with a throwaway host key; a real integration pins the host key.
        ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        ssh.connect(
            self.target.host,
            port=self.target.port,
            username=self.target.username,
            password=self.target.password,
            look_for_keys=False,
            allow_agent=False,
            timeout=15,
        )
        self._ssh = ssh
        self._sftp = ssh.open_sftp()
        self._makedirs(self.target.inbound_dir)
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        if self._sftp is not None:
            self._sftp.close()
        if self._ssh is not None:
            self._ssh.close()

    @property
    def sftp(self) -> paramiko.SFTPClient:
        if self._sftp is None:
            raise RuntimeError("SftpDropZone must be used as a context manager")
        return self._sftp

    def _makedirs(self, path: str) -> None:
        current = ""
        for part in path.strip("/").split("/"):
            current = f"{current}/{part}"
            try:
                if not stat.S_ISDIR(self.sftp.stat(current).st_mode or 0):
                    raise RuntimeError(f"{current} exists and is not a directory")
            except FileNotFoundError:
                self.sftp.mkdir(current)

    def path(self, name: str) -> str:
        return f"{self.target.inbound_dir}/{name}"

    def put(self, name: str, data: bytes) -> str:
        final = self.path(name)
        temp = self.path(f".{name}.part")
        self.sftp.putfo(io.BytesIO(data), temp)
        self.sftp.posix_rename(temp, final)  # readers never see a half-written file
        return final

    def remove(self, name: str) -> None:
        with contextlib.suppress(FileNotFoundError):
            self.sftp.remove(self.path(name))

    def drop(self, day: SchemeDay, outcome: Outcome) -> str:
        data, checksum = render_scheme_file(day, outcome)
        trigger = checksum_file_name(day.scheme, day.business_date)
        self.remove(trigger)  # never leave an old trigger next to a new data file
        path = self.put(data_file_name(day.scheme, day.business_date), data)
        self.put(trigger, checksum.encode())
        return path

    def withdraw(self, day: SchemeDay) -> None:
        self.remove(checksum_file_name(day.scheme, day.business_date))
        self.remove(data_file_name(day.scheme, day.business_date))


# --- orchestration of one simulation ----------------------------------------------------------


@dataclass
class SimulationResult:
    plan: dict[tuple[date, str], Outcome]
    days: dict[tuple[date, str], SchemeDay]
    late_uploader: threading.Thread | None = None

    def expected(self, business_date: date, scheme: str) -> ExpectedRecon:
        return self.days[(business_date, scheme)].expected

    def wait_for_late_files(self, timeout: float | None = None) -> None:
        if self.late_uploader is not None:
            self.late_uploader.join(timeout)


def run_simulation(
    *,
    dates: Iterable[date],
    schemes: Sequence[str],
    scenario: str,
    seed: int,
    sftp: SftpTarget,
    dsn: str,
    late_seconds: float = 90.0,
    block_on_late: bool = True,
    min_txns: int = 300,
    max_txns: int = 600,
    log: Callable[[str], None] = print,
) -> SimulationResult:
    """Seed the ledger and drop the files. Late files are uploaded after ``late_seconds``."""
    plan = plan_outcomes(scenario, dates, schemes, seed)
    days = {
        key: generate_scheme_day(seed, key[0], key[1], min_txns=min_txns, max_txns=max_txns) for key in plan
    }

    with psycopg.connect(dsn, autocommit=True) as conn:
        ensure_schema(conn)
        rows = sum(replace_ledger(conn, d.business_date, d.scheme, d.ledger) for d in days.values())
    log(f"Ledger seeded: {len(days)} scheme-days, {rows:,} rows in core.ledger_transactions")

    late: list[SchemeDay] = []
    with SftpDropZone(sftp) as zone:
        for key in sorted(plan):
            outcome, day = plan[key], days[key]
            label = f"{day.business_date}  {day.scheme:<7} {outcome.value:<13} {len(day.details):>4} records"
            if outcome is Outcome.MISSING:
                zone.withdraw(day)
                log(f"{label}  -> never sent")
            elif outcome is Outcome.LATE:
                zone.withdraw(day)
                late.append(day)
                log(f"{label}  -> held back {late_seconds:g}s")
            else:
                log(f"{label}  -> {zone.drop(day, outcome)}")

    result = SimulationResult(plan=plan, days=days)
    if late:

        def upload_late() -> None:
            time.sleep(late_seconds)
            with SftpDropZone(sftp) as late_zone:
                for day in late:
                    log(f"Late file arrived: {late_zone.drop(day, Outcome.ON_TIME)}")

        if block_on_late:
            log(f"Waiting {late_seconds:g}s, then dropping {len(late)} late file(s)...")
            upload_late()
        else:
            result.late_uploader = threading.Thread(target=upload_late, name="late-uploader", daemon=True)
            result.late_uploader.start()
    return result


# --- command line -----------------------------------------------------------------------------


def resolve_dates(days: int, explicit: Sequence[date] | None, today: date) -> list[date]:
    """Explicit dates win; otherwise the ``days`` business dates before ``today``."""
    if explicit:
        return sorted(set(explicit))
    if days < 1:
        raise ValueError("--days must be at least 1")
    return [today - timedelta(days=offset) for offset in range(days, 0, -1)]


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m acme_settlement.simulator",
        description="Drop synthetic Acme Payments scheme files on SFTP and seed the internal ledger.",
    )
    parser.add_argument("--days", type=int, default=3, help="the N business dates before today (UTC)")
    parser.add_argument(
        "--date",
        dest="dates",
        action="append",
        type=date.fromisoformat,
        help="business date YYYY-MM-DD; repeat for several (overrides --days)",
    )
    parser.add_argument("--scenario", choices=SCENARIOS, default="demo")
    parser.add_argument("--scheme", type=str.upper, help="only this scheme (e.g. to resend one file)")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--late-seconds", type=float, default=90.0, help="delay for late files")
    parser.add_argument("--min-txns", type=int, default=300)
    parser.add_argument("--max-txns", type=int, default=600)
    parser.add_argument("--json", action="store_true", help="print the expected reconciliation as JSON")
    parser.add_argument(
        "--today", type=date.fromisoformat, help="pretend today is YYYY-MM-DD (reproducible runs)"
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    today = args.today or datetime.now(UTC).date()
    dates = resolve_dates(args.days, args.dates, today)
    schemes: tuple[str, ...] = (args.scheme,) if args.scheme else Settings.from_env().schemes
    dsn = os.environ.get("SIM_TARGET_DSN")
    if not dsn:
        raise SystemExit("missing environment variable SIM_TARGET_DSN")

    print(
        f"Acme Payments simulator | seed {args.seed} | scenario {args.scenario} | "
        f"{len(dates)} day(s) x {len(schemes)} scheme(s)"
    )
    result = run_simulation(
        dates=dates,
        schemes=schemes,
        scenario=args.scenario,
        seed=args.seed,
        sftp=SftpTarget.from_env(),
        dsn=dsn,
        late_seconds=args.late_seconds,
        min_txns=args.min_txns,
        max_txns=args.max_txns,
    )
    if args.json:
        expected = [
            {"business_date": d.isoformat(), "scheme": s, "outcome": result.plan[(d, s)].value}
            | asdict(result.expected(d, s))
            for d, s in sorted(result.plan)
        ]
        json.dump(expected, sys.stdout, indent=2)
        print()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
