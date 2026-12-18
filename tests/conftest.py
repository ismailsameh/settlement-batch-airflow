"""Shared fixtures. Tests never touch real systems unless they are marked ``e2e``."""

from __future__ import annotations

import os
from datetime import date
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]

# Airflow reads its configuration when first imported, so set safe defaults before any test module
# imports it: a throwaway AIRFLOW_HOME inside the repo, this repo's dags folder, no example DAGs.
os.environ.setdefault("AIRFLOW_HOME", str(ROOT / ".airflow-test"))
os.environ.setdefault("AIRFLOW__CORE__DAGS_FOLDER", str(ROOT / "dags"))
os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")

from acme_settlement.simulator import SchemeDay, generate_scheme_day  # noqa: E402

BUSINESS_DATE = date(2026, 12, 10)


@pytest.fixture
def scheme_day() -> SchemeDay:
    """A small, deterministic NOVA day with a few planted breaks."""
    return generate_scheme_day(42, BUSINESS_DATE, "NOVA", min_txns=8, max_txns=12)
