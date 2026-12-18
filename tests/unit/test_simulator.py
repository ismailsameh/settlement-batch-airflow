from __future__ import annotations

import re
from datetime import date, timedelta

import pytest

from acme_settlement.simulator import (
    Outcome,
    generate_scheme_day,
    plan_outcomes,
    render_scheme_file,
    resolve_dates,
)
from acme_settlement.validation import validate_settlement_file

DAY = date(2026, 12, 10)
SCHEMES = ("NOVA", "ORBIT", "QUASAR")


def test_same_seed_gives_identical_files() -> None:
    first = render_scheme_file(generate_scheme_day(7, DAY, "ORBIT"), Outcome.ON_TIME)
    second = render_scheme_file(generate_scheme_day(7, DAY, "ORBIT"), Outcome.ON_TIME)
    other = render_scheme_file(generate_scheme_day(8, DAY, "ORBIT"), Outcome.ON_TIME)
    assert first == second
    assert first != other


@pytest.mark.parametrize("seed", range(10))
def test_planted_breaks_add_up(seed: int) -> None:
    day = generate_scheme_day(seed, DAY, "NOVA", min_txns=50, max_txns=80)
    exp = day.expected
    assert exp.ledger_count == len(day.ledger) == exp.matched + exp.amount_mismatch + exp.missing_in_scheme
    assert exp.scheme_count == len(day.details) == exp.matched + exp.amount_mismatch + exp.missing_in_ledger
    ledger = {r.txn_id: r.amount_minor for r in day.ledger}
    scheme = {d.txn_id: d.amount_minor for d in day.details}
    assert len(ledger.keys() - scheme.keys()) == exp.missing_in_scheme
    assert len(scheme.keys() - ledger.keys()) == exp.missing_in_ledger
    assert sum(1 for t in ledger.keys() & scheme.keys() if ledger[t] != scheme[t]) == exp.amount_mismatch
    assert all(d.amount_minor > 0 for d in day.details)


@pytest.mark.parametrize(
    ("outcome", "valid"),
    [
        (Outcome.ON_TIME, True),
        (Outcome.LATE, True),
        (Outcome.BAD_TRAILER, False),
        (Outcome.BAD_CHECKSUM, False),
    ],
)
def test_rendered_outcomes_validate_as_expected(outcome: Outcome, valid: bool) -> None:
    day = generate_scheme_day(42, DAY, "QUASAR", min_txns=20, max_txns=30)
    data, checksum = render_scheme_file(day, outcome)
    result = validate_settlement_file(scheme="QUASAR", business_date=DAY, data=data, checksum_text=checksum)
    assert result.ok is valid


def test_files_contain_tokens_never_card_numbers() -> None:
    data, _ = render_scheme_file(generate_scheme_day(42, DAY, "NOVA"), Outcome.ON_TIME)
    details = [line.split("|") for line in data.decode().splitlines()[1:-1]]
    assert all(re.fullmatch(r"tok_[0-9a-f]{16}", fields[2]) for fields in details)
    # No field anywhere is a 13-19 digit number (the shape of a card number).
    assert not any(re.fullmatch(r"\d{13,19}", field) for fields in details for field in fields)


def test_demo_plan_shows_one_late_and_one_bad_file() -> None:
    days = [DAY, DAY + timedelta(days=1), DAY + timedelta(days=2)]
    plan = plan_outcomes("demo", days, SCHEMES, seed=42)
    unusual = {key: outcome for key, outcome in plan.items() if outcome is not Outcome.ON_TIME}
    assert unusual == {(days[1], "ORBIT"): Outcome.LATE, (days[2], "QUASAR"): Outcome.BAD_TRAILER}


def test_random_plan_is_reproducible_and_covers_every_outcome() -> None:
    days = [DAY + timedelta(days=i) for i in range(60)]
    plan = plan_outcomes("random", days, SCHEMES, seed=42)
    assert plan == plan_outcomes("random", days, SCHEMES, seed=42)
    assert set(plan.values()) == set(Outcome)


def test_single_outcome_scenario_applies_to_every_file() -> None:
    plan = plan_outcomes("missing", [DAY], SCHEMES, seed=1)
    assert set(plan.values()) == {Outcome.MISSING}
    with pytest.raises(ValueError, match="unknown scenario"):
        plan_outcomes("sometimes", [DAY], SCHEMES, seed=1)


def test_resolve_dates() -> None:
    today = date(2026, 12, 16)
    assert resolve_dates(3, None, today) == [date(2026, 12, 13), date(2026, 12, 14), date(2026, 12, 15)]
    assert resolve_dates(3, [date(2026, 1, 2), date(2026, 1, 1), date(2026, 1, 2)], today) == [
        date(2026, 1, 1),
        date(2026, 1, 2),
    ]
    with pytest.raises(ValueError, match="at least 1"):
        resolve_dates(0, None, today)
