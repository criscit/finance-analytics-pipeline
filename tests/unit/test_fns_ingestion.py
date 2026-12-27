"""Verify FNS snapshot checks before raw replacement."""

import duckdb
import pandas as pd
import pytest

from src.ingestion.fns import validate_snapshot


def test_fns_snapshot_validation() -> None:
    """Reject duplicate lines, missing totals, unknown sellers and older data."""
    row = {
        "seller": "Shop",
        "inn": "0123456789",
        "fiscal_drive": "123",
        "document": "456",
        "receipt_time": "2026-01-01T10:00:00",
        "receipt_total": "12.50",
        "operation": "2",
        "amount": "10.00",
        "line": "1",
    }
    second = {**row, "line": "2", "amount": "2.50"}
    allowed = {row["inn"]: row["seller"]}
    with duckdb.connect() as con:
        validate_snapshot(con, pd.DataFrame([row, second]), allowed)
        for change in (
            {"line": "1"},
            {"amount": "2.49"},
            {"inn": "9999999999"},
            {"receipt_time": "2025-12-31"},
        ):
            with pytest.raises(ValueError):
                validate_snapshot(con, pd.DataFrame([row, {**second, **change}]), allowed)
