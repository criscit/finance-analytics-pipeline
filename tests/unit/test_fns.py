"""Verify receipt filtering and fiscal settlement fields."""

from pathlib import Path

import pytest

pytest.importorskip("playwright.sync_api")

from scripts.fetch.fns import items, select_receipts, sellers  # noqa: E402


def test_fns_scope(tmp_path: Path) -> None:
    """Include January 1 and exclude unknown sellers and older receipts."""
    config = tmp_path / "sellers.csv"
    config.write_text("inn,seller\n0123456789,Shop\n", encoding="utf-8")
    row = {"createdDate": "2026-01-01T00:00:00", "kktOwnerInn": "0123456789"}
    rows = [row, {**row, "createdDate": "2025-12-31"}, {**row, "kktOwnerInn": "0123456780"}]
    assert select_receipts(rows, sellers(config)) == [row]
    config.write_text("inn,seller\n", encoding="utf-8")
    with pytest.raises(ValueError):
        sellers(config)


def test_receipt_items() -> None:
    """Retain the payment stage and reject mismatched receipts."""
    row = {
        "kktOwnerInn": "0123456789",
        "fiscalDriveNumber": "1",
        "fiscalDocumentNumber": "2",
        "totalSum": "30.00",
    }
    doc = {
        "userInn": row["kktOwnerInn"],
        "dateTime": "2026-01-01",
        "totalSum": 30,
        "operationType": 1,
        "prepaidSum": 30,
        "items": [{"name": "Milk", "price": 15, "quantity": 2, "sum": 30, "paymentType": 4}],
    }
    (line,) = items(row, doc, "Shop")
    assert (line["payment_type"], line["prepaid"], line["amount"]) == (4, 30, 30)
    unnamed = items(row, {**doc, "items": [{"sum": 30}]}, "Shop")
    assert unnamed[0]["product"] is None
    assert unnamed[0]["amount"] == 30
    with pytest.raises(ValueError):
        items(row, {**doc, "userInn": "0123456780"}, "Shop")
