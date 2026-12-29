"""Refresh daily reference prices used by the transaction report."""

import json
import math
import os
import re
from bisect import bisect_right
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from xml.etree import ElementTree

import duckdb

FIAT = {"USD": "R01235", "KGS": "R01370"}
USD_PEG = {"USDT", "USDC", "USDe", "FDUSD"}
MAX_CARRY_DAYS = 14
RATE_TABLE = "prod_core.dim_exchange_rate"
LEGS = "prod_integration_mart.view_transaction_legs"


def parse_cbr(payload: bytes, code: str) -> dict[date, float]:
    """Convert CBR quotations to RUB per single unit, including KGS lots."""
    root = ElementTree.fromstring(payload.decode("cp1251"))
    if root.get("ID") != code:
        raise ValueError(f"Unexpected CBR currency for {code}")
    prices = {}
    for row in root.findall("Record"):
        day = datetime.strptime(row.attrib["Date"], "%d.%m.%Y").date()
        price = float(row.findtext("Value", "").replace(",", ".")) / int(
            row.findtext("Nominal", "")
        )
        if not math.isfinite(price) or price <= 0 or day in prices:
            raise ValueError(f"Invalid CBR quote for {code} on {day}")
        prices[day] = price
    return prices


def fiat_quotes(code: str, days: list[date]) -> dict[date, tuple[date, float]]:
    """Apply the latest effective official rate on or before each report date."""
    params = urlencode(
        {
            "date_req1": (min(days) - timedelta(days=MAX_CARRY_DAYS)).strftime("%d/%m/%Y"),
            "date_req2": max(days).strftime("%d/%m/%Y"),
            "VAL_NM_RQ": code,
        }
    )
    with urlopen(f"https://www.cbr.ru/scripts/XML_dynamic.asp?{params}", timeout=30) as response:
        prices = parse_cbr(response.read(), code)
    return effective_quotes(prices, days)


def effective_quotes(prices: dict[date, float], days: list[date]) -> dict[date, tuple[date, float]]:
    """Carry holiday quotes forward without looking ahead or using a stale series."""
    dates = sorted(prices)
    result = {}
    for day in days:
        i = bisect_right(dates, day) - 1
        if i < 0 or (day - dates[i]).days > MAX_CARRY_DAYS:
            raise ValueError(f"No effective CBR quote for {day}")
        result[day] = (dates[i], prices[dates[i]])
    return result


def market_close(symbol: str, day: date) -> tuple[float, str]:
    """Look up a missing daily USDT close and require the exact UTC candle."""
    if not re.fullmatch(r"[A-Za-z0-9]+", symbol) or day >= datetime.now(UTC).date():
        raise ValueError(f"No closed daily candle for {symbol} on {day}")
    start = (day - date(1970, 1, 1)).days * 86400
    ms = start * 1000
    pair = symbol.upper()
    sources = [
        (
            "Binance",
            f"https://api.binance.com/api/v3/klines?symbol={pair}USDT"
            f"&interval=1d&startTime={ms}&endTime={ms+86399999}&limit=1",
            ms,
            4,
        ),
        (
            "KuCoin",
            f"https://api.kucoin.com/api/v1/market/candles?type=1day&symbol={pair}-USDT"
            f"&startAt={start}&endAt={start+86399}",
            start,
            2,
        ),
        (
            "OKX",
            f"https://www.okx.com/api/v5/market/history-candles?instId={pair}-USDT"
            f"&bar=1Dutc&after={ms+86400000}&limit=1",
            ms,
            4,
        ),
    ]
    for source, url, expected, index in sources:
        try:
            request = Request(url, headers={"User-Agent": "finance-analytics-pipeline/1.0"})
            with urlopen(request, timeout=15) as response:
                data = json.load(response)
            candle = (data["data"] if isinstance(data, dict) else data)[0]
            price = float(candle[index])
            if int(candle[0]) == expected and math.isfinite(price) and price > 0:
                return price, source
        except (URLError, TimeoutError, ValueError, IndexError, KeyError, TypeError):
            continue
    raise ValueError(f"No historical USD quote for {symbol} on {day}")


def _manual_inputs(
    con: duckdb.DuckDBPyConnection, directory: Path
) -> dict[tuple[date, str], float]:
    """Import immutable FX trades and stage daily RUB quotes before fetching missing rates."""
    con.execute(
        """
        create table if not exists prod_core.manual_fx_transactions (
            trade_id varchar primary key check (trim(trade_id) <> ''),
            trade_dt date not null,
            currency_cd varchar not null check (regexp_full_match(currency_cd, '[A-Z]{3}')
                and currency_cd <> 'RUB'),
            units decimal(28,10) not null check (units <> 0),
            price_rub decimal(28,10) check (price_rub > 0),
            fee_rub decimal(18,2) not null default 0 check (fee_rub >= 0)
        )
    """
    )
    trades = directory / "manual_fx_transactions.csv"
    if trades.is_file():
        con.execute(
            """
            create temp table incoming_fx as
            select trade_id, trade_dt::date as trade_dt, upper(trim(currency_cd)) as currency_cd,
                   units::decimal(28,10) as units, price_rub::decimal(28,10) as price_rub,
                   coalesce(fee_rub::decimal(18,2), 0) as fee_rub
            from read_csv(?, header=true, all_varchar=true, delim=',')
        """,
            [str(trades)],
        )
        if con.sql(
            """
            select trade_id from incoming_fx group by trade_id having count(*) > 1
            union all
            select i.trade_id from incoming_fx i join prod_core.manual_fx_transactions t
              using (trade_id) where i is distinct from t
        """
        ).fetchone():
            raise ValueError("Duplicate or conflicting manual FX trade_id")
        con.execute(
            "insert into prod_core.manual_fx_transactions select * from incoming_fx "
            "on conflict do nothing"
        )

    path = directory / "manual_rates.csv"
    quotes: dict[tuple[date, str], float] = {}
    if path.is_file():
        for day, raw_code, rub in con.execute(
            """
            select rate_dt::date, trim(currency_cd), rate_rub::double
            from read_csv(?, header=true, all_varchar=true, delim=',')
        """,
            [str(path)],
        ).fetchall():
            if not day or not raw_code or not rub or not math.isfinite(rub) or rub <= 0:
                raise ValueError("Invalid manual rate")
            code = raw_code.upper() if raw_code.upper() in (*FIAT, "RUB") else raw_code
            if code == "RUB" or (day, code) in quotes:
                raise ValueError(f"Unexpected or duplicate manual rate for {code} on {day}")
            quotes[day, code] = rub
    return quotes


def _required_rates(con: duckdb.DuckDBPyConnection) -> list[tuple[date, str, float | None]]:
    needed = con.sql(
        f"""
        select transacted_at::date, currency,
            case when count(distinct reference_price_usd) = 1 then min(reference_price_usd) end
        from {LEGS} group by 1, 2
        union all
        select distinct trade_dt, 'USD', null from prod_core.manual_fx_transactions
        union all
        select distinct trade_dt, currency_cd, null from prod_core.manual_fx_transactions
        where price_rub is null and currency_cd in ('USD','KGS')
        union all
        select current_date, currency_cd, null from prod_core.manual_fx_transactions
        where currency_cd in ('USD','KGS') group by currency_cd having sum(units) > 0
    """
    ).fetchall()
    if con.sql(
        """select 1 from information_schema.tables
        where table_schema = 'prod_mart' and table_name = 'bybit_p2p_trades'"""
    ).fetchone():
        needed.extend(
            con.sql(
                """
            select distinct (executed_at_utc + interval '3 hours')::date, fiat_currency, null
            from prod_mart.bybit_p2p_trades
            union all select current_date, 'USD', null
        """
            ).fetchall()
        )
    if con.sql(
        """
        select 1 from information_schema.tables
        where table_schema='prod_raw' and table_name='binance_transaction_history'
    """
    ).fetchone():
        needed.extend(
            con.sql(
                """
            select distinct (utc_time + interval '3 hours')::date, coin, null
            from prod_raw.binance_transaction_history
            where operation in ('Fee','Small Assets Exchange BNB','Cash Voucher Distribution',
                                'Campaign Related Reward')
               or (operation='Token Swap - Distribution' and coin='FDUSD' and account='Spot')
        """
            ).fetchall()
        )
    return needed


def refresh_exchange_rates(db_path: str) -> int:
    """Load missing daily prices atomically. Repeated builds reuse stored prices."""
    if not Path(db_path).is_file():
        raise FileNotFoundError(db_path)
    with duckdb.connect(db_path) as con:
        con.execute(
            f"""create table if not exists {RATE_TABLE} (
            rate_dt date, currency_cd varchar, rate_rub double not null check (rate_rub > 0),
            rate_usd double not null check (rate_usd > 0), source_nm varchar not null,
            quote_dt date not null, primary key(rate_dt, currency_cd)
        )"""
        )
        con.execute("begin")
        manual = _manual_inputs(con, Path(db_path).parent)
        needed = _required_rates(con)
        cached = {
            (d, code): p
            for d, code, p in con.sql(
                f"select rate_dt, currency_cd, rate_rub from {RATE_TABLE}"
            ).fetchall()
        }
        pending = {(day, code): p for day, code, p in needed if (day, code) not in cached}
        manual = {key: p for key, p in manual.items() if key not in cached}
        pending.update(manual)
        for day in {d for d, _, _ in needed} | {d for d, _ in manual}:
            for code in ("RUB", "USD"):
                if (day, code) not in cached and (day, code) not in pending:
                    pending[day, code] = None
        if not pending:
            con.execute("commit")
            return 0
        cached.update(manual)
        quotes = {}
        for code, series in FIAT.items():
            days = [d for d, curr in pending if curr == code and (d, code) not in manual]
            if days:
                quotes[code] = fiat_quotes(series, days)
                cached.update({(d, code): p for d, (_, p) in quotes[code].items()})
        rows = []
        for (day, code), hint in pending.items():
            usd_rub = cached[day, "USD"]
            if (day, code) in manual:
                rub = manual[day, code]
                rows.append((day, code, rub, rub / usd_rub, "Manual", day))
            elif code in FIAT:
                effective, rub = quotes[code][day]
                rows.append((day, code, rub, rub / usd_rub, "CBR", effective))
            elif code == "RUB":
                rows.append((day, code, 1.0, 1 / usd_rub, "CBR", day))
            else:
                price, source = crypto_price(code, day, hint)
                rows.append((day, code, price * usd_rub, price, source, day))
        con.executemany(f"insert into {RATE_TABLE} values (?, ?, ?, ?, ?, ?)", rows)
        con.execute("commit")
        return len(rows)


def crypto_price(code: str, day: date, hint: float | None) -> tuple[float, str]:
    """Prefer a unique wallet reference price over a new public market request."""
    if code in USD_PEG:
        return 1.0, "USD peg"
    if hint is not None and math.isfinite(hint) and hint > 0:
        return hint, "Wallet export"
    return market_close(code, day)


if __name__ == "__main__":
    refresh_exchange_rates(os.environ["DUCKDB_PATH"])
