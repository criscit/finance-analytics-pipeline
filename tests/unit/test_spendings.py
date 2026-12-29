"""Check incremental exports without calling Sheets."""

import pytest

from src.spendings import plan_spendings


def test_late_arrival_duplicate_and_manual_edit() -> None:
    """An earlier timestamp and a second identical payment each append once."""
    row = ["2026-03-01", "Bank", "NONE", "Food", "NONE", "Lunch", "-10", "-1", ""]
    manual = [*row[:-1], "Keep"]
    earlier = ["2026-01-01", *row[1:]]
    _, saved = plan_spendings([[*row, "a"]], [manual], {})
    movements = [[*row, "b"], [*earlier, "c"], [*row, "a"]]
    pending, updated = plan_spendings(movements, [manual], saved)
    assert pending == [earlier, row]
    assert plan_spendings(movements, [manual, *pending], updated) == ([], updated)
    with pytest.raises(ValueError, match="corrected"):
        plan_spendings([[*earlier, "a"]], [manual], saved)
