"""Verify WB receipt lines, wallet refunds and cash movement through DuckDB."""

from datetime import datetime
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock, patch

import duckdb
import pytest

from scripts.fetch.sources import wb
from src.datacontract_io.contracts import DataContract
from src.datacontract_io.readers import make_reader
from src.datacontract_io.writers import RawParquetWriter
from src.duckdb_utils import ingest_parquet_to_duckdb


def test_wallet_dates_across_new_year() -> None:
    """Keep the original year when reading December history in January."""
    january = datetime(2027, 1, 1)
    december = wb._parse_wb_datetime("22 декабря, вторник, 15:16", reference=january)
    assert december == datetime(2026, 12, 22, 15, 16)
    assert wb._parse_wb_datetime("1 января", reference=december) == datetime(2026, 1, 1)
    assert wb._parse_wb_datetime("1 января", reference=january) == january
    assert wb._parse_wb_datetime("27 июня 2025", reference=january) == datetime(2025, 6, 27)


def _card(kind: str, amount: str, status: str = "") -> dict[str, str]:
    return {
        "transaction_dttm": "2026-10-16 14:27:00",
        "type": kind,
        "status": status,
        "commission_rub": "0",
        "order_amt_rub": amount,
        "op_id": "",
        "raw_details": "",
    }


def test_receipt_and_partial_refund_in_duckdb(tmp_path: Path) -> None:
    """Keep equal-price lines distinct and book a later refund once."""
    payment = _card("Оплата", "-4587")
    refund = _card("Возврат", "1662", "Успех")
    refund["transaction_dttm"] = "2026-10-19 10:00:00"
    receipts = [{"index": "0", "amount_abs": "4587", "date_text": "16 октября 2026"}]
    items = [
        {"order_item_num": str(i), "item": "Product", "item_amt_rub": total}
        for i, total in enumerate(("1263.00", "1662.00", "1662.00"), 1)
    ]
    with (
        patch.object(wb, "_load_receipt_index", return_value=receipts),
        patch.object(wb, "_read_receipt_items", return_value=("receipt", items)) as read,
    ):
        ctx = MagicMock()
        rows = wb._build_rows(ctx, [refund, payment])
        read.assert_called_once_with(ctx.page, 0)
    assert [row["cash_flow_rub"] for row in rows] == ["1662", "-1263.00", "-1662.00", "-1662.00"]
    assert rows[0]["transaction_dttm"] == refund["transaction_dttm"]
    assert not rows[0]["receipt_url"] and not rows[0]["item"]
    assert all(row["order_amt_rub"] == "-4587" for row in rows[1:])

    contract = DataContract.from_yaml("data/contracts/wb_transactions.yaml")
    assert list(rows[0]) == contract.expected_columns()
    path = tmp_path / "wb.csv"
    wb.write_csv(path, rows)
    df = make_reader(contract).read(str(path))
    parquet = RawParquetWriter(contract).write(df, output_path=str(tmp_path / "wb.parquet"))
    with duckdb.connect() as con:
        ingest_parquet_to_duckdb(con, "prod_raw", contract.dataset, parquet)
        result = con.execute(
            """select count(*), count(item), sum(cash_flow_rub::decimal(18,2))
               from prod_raw.wb_transactions"""
        ).fetchone()
        assert result == (4, 3, -2925)


def test_credits_and_failed_operations_do_not_consume_receipts() -> None:
    """A failed debit must leave its receipt available for a successful retry."""
    cards = [
        _card("Пополнение по СБП", "1000"),
        _card("Оплата", "-199", "Отклонена"),
        _card("Возврат", "199", "Не удался"),
        _card("Возврат", "199", "Успех"),
    ]
    with patch.object(wb, "_load_receipt_index") as load:
        rows = wb._build_rows(MagicMock(), cards)
        load.assert_not_called()
    assert [row["cash_flow_rub"] for row in rows] == ["1000", "0", "0", "199"]


@pytest.mark.parametrize(
    ("totals", "flows"),
    [
        ([], ["-99.90"]),
        (["60.00", "39.90"], ["-60.00", "-39.90"]),
        (["60.00", "40.00"], ["-99.90", "0"]),
        (["60.00", ""], ["-99.90", "0"]),
    ],
)
def test_receipt_line_totals_include_quantity(totals: list[str], flows: list[str]) -> None:
    """Only distribute a debit if the receipt totals reconcile to the kopeck."""
    items = [{"item_amt_rub": total, "item_qty": "2"} for total in totals]
    with (
        patch.object(
            wb, "_load_receipt_index", return_value=[{"index": "0", "amount_abs": "99.90"}]
        ),
        patch.object(wb, "_read_receipt_items", return_value=("receipt", items)),
    ):
        rows = wb._build_rows(MagicMock(), [_card("Оплата", "-99.90")])
    assert [row["cash_flow_rub"] for row in rows] == flows
    assert sum(Decimal(row["cash_flow_rub"]) for row in rows) == Decimal("-99.90")


def test_negative_refund_is_not_a_purchase() -> None:
    """Stop on a sign contradiction instead of assigning a purchase receipt."""
    with pytest.raises(ValueError, match="refund must be a credit"):
        wb._build_rows(MagicMock(), [_card("Возврат", "-99", "Успех")])
