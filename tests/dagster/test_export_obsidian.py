"""Regression coverage for local annual publishing."""

from pathlib import Path

import duckdb
import pytest
from openpyxl import load_workbook

from src.workbooks import publish


def test_annual_export(tmp_path: Path) -> None:
    """Preserve edits and stable files across retries, backfills and rollover."""
    with duckdb.connect() as db:
        db.execute(
            """
        create schema prod_integration_mart;
        set schema='prod_integration_mart';
        create table view_transactions as select timestamp '2026-03-01' transacted_at,
            'bank' platform_name,'Needs' expense_type,'Food' category,'NONE' subcategory,
            '=literal' description,22980.425000000003::double amount_rub,148.14701557499998::double amount_usd,null as comment,'tx' movement_id;
        create table view_assets as select 'Asset' as type,'bank' platform_name,
            'Cash' category,null description, 1 amount_currency,'USD' currency,
            null amount_rub,1 amount_usd,3.38::decimal(10,2) apy_pct,'finance-analytics-pipeline' as source,
            null as comments;
        create schema prod_core;
        create table prod_core.dim_exchange_rate as
            select date '2026-03-01' rate_dt,'USD' currency_cd,80.0 rate_rub;
        create table view_pnl_events as select 1 event_id, timestamp '2026-02-01' transacted_at,
            'p' portfolio,'a' instrument,1 seq,80 current_usd_rub;
        """
        )
        old_folder = tmp_path / "src"
        old_folder.mkdir()
        (old_folder / "assets.csv").write_text("obsolete snapshot")
        publish(db, tmp_path, 2026)
        path = tmp_path / "Finance 2026.xlsx"
        book = load_workbook(path)
        sheet = book["Spendings"]
        assert sheet["F2"].data_type == "s"
        assert sheet.column_dimensions["J"].hidden
        sheet["D2"] = "Edited"
        sheet["I2"] = "keep"
        sheet.append([sheet["A2"].value, "Cash"])
        book["Assets"].append(["Asset", "manual"])
        book.save(path)
        publish(db, tmp_path, 2026)
        # The first refresh puts manual assets before the managed block.
        version = path.stat().st_mtime_ns
        publish(db, tmp_path, 2026)
        assert version == path.stat().st_mtime_ns
        lock = tmp_path / ("~$" + path.name)
        lock.touch()
        with pytest.raises(RuntimeError, match="locked"):
            publish(db, tmp_path, 2027)
        lock.unlink()
        db.execute(
            "insert into view_transactions select * replace ('backfill' as movement_id) from view_transactions"
        )
        publish(db, tmp_path, 2027)
        assert not path.exists()
        archived = load_workbook(tmp_path / "Archive" / path.name)["Spendings"]
        assert archived.max_row == 4
        assert archived["D2"].value == "Edited"
        assert archived["I2"].value == "keep"
        assert archived["B3"].value == "Cash"
        current = load_workbook(tmp_path / "Finance 2027.xlsx")
        assert current["Assets"]["B2"].value == "manual"
        assert current["Spendings"].max_row == 1
