"""Check item-level Ozon purchases and independent bank refunds."""

from datetime import datetime
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock, patch

import duckdb
import pytest

from scripts.fetch.__main__ import _snapshot_window
from scripts.fetch.sources import ozon
from src.datacontract_io.contracts import DataContract
from src.datacontract_io.readers import make_reader
from src.datacontract_io.writers import RawParquetWriter
from src.duckdb_utils import ingest_parquet_to_duckdb


def test_snapshot_window(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep earlier rows and refresh every operation at the inclusive boundary."""
    monkeypatch.setenv("FINANCE_REPORT_START_DATE", "2024-01-01")
    db = tmp_path / "example.duckdb"
    first = datetime(2024, 1, 1)
    assert _snapshot_window("ozon", db, incremental=True) == (first, [])
    contract = DataContract.from_yaml("data/contracts/ozon_transactions.yaml")
    columns = ", ".join(f"{name} varchar" for name in contract.expected_columns())
    with duckdb.connect(str(db)) as con:
        con.execute("create schema prod_raw")
        con.execute(f"create table prod_raw.ozon_transactions ({columns})")
        con.execute(
            """insert into prod_raw.ozon_transactions (transaction_dttm, operation_id)
            values ('2024-01-01 23:59:59', 'older'), ('2024-01-02 00:00:00', 'boundary'),
                   ('2024-01-09 16:00:00', 'latest')"""
        )
    cutoff, history = _snapshot_window("ozon", db, incremental=True)
    assert cutoff == datetime(2024, 1, 2)
    assert [row["operation_id"] for row in history] == ["older"]
    assert not ozon._reached_cutoff([{"transaction_dttm": "2024-01-02 00:00:00"}], cutoff)
    assert _snapshot_window("ozon", db, incremental=False) == (first, [])
    monkeypatch.setenv("FINANCE_REPORT_START_DATE", "2025-01-01")
    cutoff, history = _snapshot_window("ozon", db, incremental=True)
    assert cutoff == datetime(2025, 1, 1)
    assert len(history) == 3


def _items(*prices: str) -> list[dict[str, str]]:
    return [
        {
            "order_item_num": str(index),
            "item_status": "Получен",
            "item": f"Product {index}",
            "item_amt_rub": price,
        }
        for index, price in enumerate(prices, start=1)
    ]


def test_partial_refund_keeps_five_original_items_in_duckdb(tmp_path: Path) -> None:
    """Keep the original items and credit only the amount on the return receipt."""
    page = MagicMock(url=f"{ozon.URL_OZON}/purchase?source=test")
    purchase = ["02.03.2026, 18:29", "Успешная покупка", "−3 158 ₽"]
    refund = ["04.03.2026, 19:45", "Успешный возврат", "+635 ₽"]
    items = _items("787", "635", "644", "621", "471")
    with (
        patch.object(ozon, "_wait_for_detail_lines", side_effect=[purchase, refund]),
        patch.object(ozon, "_click_order_and_read_items", return_value=("order", items)) as read,
        patch.object(ozon, "_order_url", return_value="return"),
    ):
        rows = ozon._read_operation_detail(page, "Покупка")
        page.url = f"{ozon.URL_OZON}/refund"
        rows.extend(ozon._read_operation_detail(page, "Возврат"))
        read.assert_called_once_with(page)

    assert [row["cash_flow_rub"] for row in rows] == ["-787", "-635", "-644", "-621", "-471", "635"]
    assert rows[-1]["order_url"] == "return"
    assert rows[-1]["transaction_dttm"] == "2026-03-04 19:45:00"
    assert not rows[-1]["item"]
    path = tmp_path / "ozon.csv"
    ozon.write_csv(path, rows)
    contract = DataContract.from_yaml("data/contracts/ozon_transactions.yaml")
    assert list(rows[0]) == contract.expected_columns()
    df = make_reader(contract).read(str(path))
    parquet = RawParquetWriter(contract).write(df, output_path=str(tmp_path / "ozon.parquet"))
    with duckdb.connect() as con:
        ingest_parquet_to_duckdb(con, "prod_raw", contract.dataset, parquet)
        operations = con.execute(
            """
            select operation_id, count(*), count(item), sum(cash_flow_rub::decimal(18,2))
            from prod_raw.ozon_transactions group by operation_id order by operation_id
            """
        ).fetchall()
        assert operations == [("purchase", 5, 5, -3158), ("refund", 1, 0, 635)]
        assert con.execute(
            "select sum(cash_flow_rub::decimal(18,2)) from prod_raw.ozon_transactions"
        ).fetchone() == (-2523,)


@pytest.mark.parametrize(
    ("status", "amount", "prices", "expected"),
    [
        ("Покупка не удалась", "-99", (), ["0"]),
        ("Возврат не удался", "99", (), ["0"]),
        ("Успешная покупка", "-99.90", (), ["-99.90"]),
        ("Успешная покупка", "-99.90", ("50", "50"), ["-99.90", "0"]),
        ("Успешная покупка", "-99.90", ("50", "49.90"), ["-50", "-49.90"]),
        ("Успешный возврат", "99.90", (), ["99.90"]),
    ],
)
def test_book_bank_amount_once(
    status: str, amount: str, prices: tuple[str, ...], expected: list[str]
) -> None:
    """Do not multiply the payment by the number of items or count declined attempts."""
    rows = ozon._operation_rows({"status": status, "order_amt_rub": amount}, _items(*prices))
    assert [row["cash_flow_rub"] for row in rows] == expected
    assert all(Decimal(row["order_amt_rub"]) == Decimal(amount) for row in rows)


def test_distinct_refunds_in_same_minute_survive_repeated_history_rows() -> None:
    """Only repeated visits to the same bank operation should be deduplicated."""
    first = {
        "operation_id": "first",
        "transaction_dttm": "2026-03-04 19:45:00",
        "order_amt_rub": "635",
        "status": "Успешный возврат",
        "order_item_num": "",
    }
    second = {**first, "operation_id": "second"}
    rows: list[dict[str, str]] = []
    ozon._append_new_rows(rows, set(), [first, second, first])
    assert rows == [first, second]


@pytest.mark.parametrize("gap", [False, True])
def test_virtual_history_overlap_and_missing_rows(tmp_path: Path, gap: bool) -> None:
    """Recycled cells with the same text must be read once per stable index."""
    page = MagicMock()
    ctx = ozon.FetchCtx(page, ozon.SOURCE, None, tmp_path)
    original = [(0, None), (1, "Возвраты")]
    after_scroll = [(1, "Возвраты"), (3 if gap else 2, "Возвраты")]
    detail = {
        "transaction_dttm": "2026-03-04 19:45:00",
        "order_amt_rub": "635",
        "status": "Успешный возврат",
        "order_item_num": "",
    }
    with (
        patch.object(ozon, "_scroll_history"),
        patch.object(ozon, "_scroll_position", return_value=(0, 100)),
        patch.object(ozon, "SCROLL_IDLE_LIMIT", 2),
        patch.object(ozon, "_visible_entries", side_effect=[original, after_scroll]),
        patch.object(ozon, "_click_visible_operation") as click,
        patch.object(ozon, "_back_to_operations_list"),
        patch.object(
            ozon,
            "_read_operation_detail",
            side_effect=[[dict(detail, operation_id=key)] for key in ("first", "second")],
        ),
    ):
        if gap:
            with pytest.raises(RuntimeError, match="Skipped Ozon history entry"):
                ozon._collect_operations(ctx)
            return
        rows = ozon._collect_operations(ctx)
        assert [row["operation_id"] for row in rows] == ["first", "second"]
        assert [call.args[1] for call in click.call_args_list] == [1, 2]
