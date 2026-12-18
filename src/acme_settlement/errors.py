"""Exception types shared by the batch steps."""

from __future__ import annotations

from collections.abc import Iterable


class SettlementError(Exception):
    """Base class for errors raised by the settlement code."""


class DataQualityError(SettlementError):
    """The input data is wrong: bad checksum, bad trailer, unparseable record, and so on.

    A retry cannot fix bad data, so the DAGs' retry policy maps this exception to
    ``RetryAction.FAIL``: the task fails at once and the failure alert goes out.
    """

    def __init__(self, problems: Iterable[str]) -> None:
        self.problems: tuple[str, ...] = tuple(problems)
        if not self.problems:
            raise ValueError("DataQualityError needs at least one problem")
        super().__init__("; ".join(self.problems))
