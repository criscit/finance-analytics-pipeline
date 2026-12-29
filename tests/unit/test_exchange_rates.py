"""Regression tests for the spending report and rate cache."""

from datetime import date
from pathlib import Path
from unittest.mock import patch

import duckdb
import pytest

from src.duckdb_utils import read_table_data_with_ordered_columns, report_date_filter
from src.exchange_rates import effective_quotes, market_close, parse_cbr, refresh_exchange_rates


def test_cbr_nominal_and_effective_date() -> None:
    """Use the last official quote without looking into the future."""
    xml = b"""<ValCurs ID="R01370">
        <Record Date="02.01.2026"><Nominal>100</Nominal><Value>94,1</Value></Record>
        <Record Date="05.01.2026"><Nominal>100</Nominal><Value>95,1</Value></Record>
    </ValCurs>"""
    prices = parse_cbr(xml, "R01370")
    sunday = date(2026, 1, 4)
    day, quote = effective_quotes(prices, [sunday])[sunday]
    assert day == date(2026, 1, 2)
    assert quote == pytest.approx(0.941)
    with pytest.raises(ValueError):
        effective_quotes(prices, [date(2026, 1, 1)])
    with pytest.raises(ValueError):
        effective_quotes(prices, [date(2026, 2, 1)])


def test_wrong_day_is_rejected() -> None:
    """A current quote must never replace a missing historical candle."""
    with patch("src.exchange_rates.urlopen"), patch("src.exchange_rates.json.load") as read:
        read.return_value = [[0, 0, 2, 0, 2]]
        with pytest.raises(ValueError, match="No historical"):
            market_close("ABC", date(2025, 1, 2))


def test_refresh_is_atomic_and_cached(tmp_path: Path) -> None:
    """A missing quote cannot publish a partially priced day."""
    db = str(tmp_path / "rates.duckdb")
    day = date(2026, 1, 2)
    with duckdb.connect(db) as con:
        con.execute("create schema prod_core")
        con.execute("create schema prod_integration_mart")
        con.execute(
            """create table prod_integration_mart.view_transaction_legs as
            select date '2026-01-02' as transacted_at, * from (values
                ('USD', null), ('KGS', null), ('USDT', null), ('BTC', 100),
                ('ABC', null)) as v(currency, reference_price_usd)"""
        )
    with (
        patch("src.exchange_rates.fiat_quotes") as fiat,
        patch("src.exchange_rates.market_close") as close,
    ):
        fiat.side_effect = lambda code, _: {day: (day, 80 if code == "R01235" else 0.8)}
        close.side_effect = ValueError("unpriced")
        with pytest.raises(ValueError, match="unpriced"):
            refresh_exchange_rates(db)
        with duckdb.connect(db) as con:
            assert con.sql("from prod_core.dim_exchange_rate").fetchall() == []
        close.side_effect = None
        close.return_value = (1.5, "test")
        assert refresh_exchange_rates(db) == 6
        assert refresh_exchange_rates(db) == 0
        assert close.call_count == 2
        assert fiat.call_count == 4
    with duckdb.connect(db) as con:
        rates = dict(
            con.sql("select currency_cd, rate_rub from prod_core.dim_exchange_rate").fetchall()
        )
        assert rates == {"USD": 80, "RUB": 1, "KGS": 0.8, "USDT": 80, "BTC": 8000, "ABC": 120}


def test_spendings_cutoff_and_comment(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Archived platforms stay out even if no current rows exist for them."""
    db = str(tmp_path / "report.duckdb")
    monkeypatch.setenv("FINANCE_REPORT_START_DATE", "2026-01-01")
    with duckdb.connect(db) as con:
        con.execute(
            """create table report as select t::timestamp as transacted_at,
            platform_name, 'Needs' as expense_type, 'Food' as category, 'NONE' as subcategory, 'Lunch' as description,
            -80 as amount_rub, -1 as amount_usd, 'manual' as comment
            from (values ('2025-12-31 23:59:59', 'Old'), ('2026-01-01', 'New')) v(t,platform_name)"""
        )
    assert read_table_data_with_ordered_columns(db, "main", "report") == [
        ["2026-01-01 00:00:00", "New", "Needs", "Food", "NONE", "Lunch", "-80", "-1", "manual"]
    ]
    monkeypatch.setenv("FINANCE_REPORT_START_DATE", "not a date")
    with pytest.raises(ValueError):
        report_date_filter()


def test_manual_rates_and_trades(tmp_path: Path) -> None:
    """Preloaded rates prevent requests and a repeated import preserves the original rows."""
    db = str(tmp_path / "manual.duckdb")
    with duckdb.connect(db) as con:
        con.execute("create schema prod_core")
        con.execute("create schema prod_integration_mart")
        con.execute(
            "create table prod_integration_mart.view_transaction_legs "
            "(transacted_at timestamp, currency varchar, reference_price_usd double)"
        )
        today = con.sql("select current_date").fetchone()[0]
    rates = tmp_path / "manual_rates.csv"
    rates.write_text(
        f"rate_dt,currency_cd,rate_rub\n{today},USD,100\n2020-01-01,USD,80\n2020-01-02,USD,90\n2020-01-03,USD,110\n"
    )
    trades = tmp_path / "manual_fx_transactions.csv"
    trades.write_text(
        "trade_id,trade_dt,currency_cd,units,price_rub,fee_rub\n"
        "a,2020-01-01,USD,10,,1\nb,2020-01-02,USD,5,90,0\nc,2020-01-03,USD,-12,110,2\n"
    )
    with patch("src.exchange_rates.urlopen", side_effect=AssertionError):
        assert refresh_exchange_rates(db) == 8
        rates.write_text(rates.read_text().replace(",80", ",88"))
        assert refresh_exchange_rates(db) == 0
        trades.write_text(trades.read_text().replace(",90,", ",99,"))
        with pytest.raises(ValueError, match="conflicting"):
            refresh_exchange_rates(db)
    with duckdb.connect(db) as con:
        assert con.sql("select count(*) from prod_core.manual_fx_transactions").fetchone() == (3,)
        assert con.sql(
            "select rate_rub,source_nm from prod_core.dim_exchange_rate "
            "where currency_cd='USD' and rate_dt='2020-01-01'"
        ).fetchone() == (80, "Manual")
