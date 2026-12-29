"""Verify that the initial Spendings migration preserves duplicate movements."""

import pytest

from scripts.snapshot_transaction_labels import reconcile

KEY = ("2026-01-01", "Bank", -1, -0.01)
FIRST = [*KEY[:2], "Needs", "Food", "", "One", *KEY[2:], "Keep"]
SECOND = [*KEY[:2], "", "Other", "", "Two", *KEY[2:]]
ROWS = [(*KEY, "a", "A", "raw", "One"), (*KEY, "b", "B", "raw", "Two")]


def test_match_duplicate_amounts_by_description() -> None:
    """Sorting must preserve manual blanks and comments."""
    assert reconcile([SECOND, FIRST], ROWS) == [
        ("a", "Bank", "A", "raw", "Needs", "Food", "", "One", "Keep"),
        ("b", "Bank", "B", "raw", "", "Other", "", "Two", ""),
    ]


def test_reject_ambiguous_or_missing_rows() -> None:
    """Do not assign labels by row position."""
    with pytest.raises(ValueError, match="Ambiguous"):
        reconcile([FIRST, [*FIRST[:-1], "Different"]], ROWS)
    with pytest.raises(ValueError, match="multiplicity"):
        reconcile([FIRST], ROWS)
