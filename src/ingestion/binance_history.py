"""Load Binance account statements stored alongside the standard export folders."""

import csv
from collections import Counter
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import duckdb
import yaml

from src.report_paths import results_dir

CONTRACT = Path(__file__).resolve().parents[2] / "data/contracts/binance_transaction_history.yaml"


def statement_paths() -> list[Path]:
    """Find both archived and pending standalone statements."""
    root = results_dir().parent
    return [
        path
        for folder in ("Archive", "To Parse")
        for path in (root / folder / "Crypto/Binance").glob("binance_transaction_history_*.csv")
    ]


def import_binance_history(db_path: str, paths: list[Path]) -> int:
    """Union overlapping exports while retaining repeated identical fills within a file."""
    contract = yaml.safe_load(CONTRACT.read_text())
    columns = [field["name"] for field in contract["columns"]]
    records = []
    for path in paths:
        occurrences: Counter[tuple[str, ...]] = Counter()
        with path.open(encoding=contract["encoding"], newline="") as stream:
            reader = csv.reader(stream, strict=True)
            if next(reader, None) != columns:
                raise ValueError(f"Unexpected Binance statement header in {path.name}")
            for row in reader:
                if len(row) != len(columns) or not all(row[:-1]):
                    raise ValueError(f"Invalid Binance statement row {reader.line_num}")
                user, timestamp, account, operation, coin, amount, remark = row
                datetime.strptime(timestamp, "%Y-%m-%d %H:%M:%S")
                value = Decimal(amount)
                if not value.is_finite() or value != value.quantize(Decimal("1e-12")):
                    raise ValueError(f"Invalid Binance amount on row {reader.line_num}")
                key = (user, timestamp, account, operation, coin, str(value.normalize()), remark)
                occurrences[key] += 1
                records.append((*key, occurrences[key]))
    with duckdb.connect(db_path) as con:
        con.execute("begin")
        con.execute("create schema if not exists prod_raw")
        con.execute(
            """
            create table if not exists prod_raw.binance_transaction_history (
              user_id varchar, utc_time timestamp, account varchar, operation varchar,
              coin varchar, amount decimal(36,12), remark varchar, occurrence integer,
              primary key(user_id,utc_time,account,operation,coin,amount,remark,occurrence)
            )
        """
        )
        before = con.execute(
            "select count(*) from prod_raw.binance_transaction_history"
        ).fetchall()[0][0]
        if records:
            con.executemany(
                "insert into prod_raw.binance_transaction_history values (?,?,?,?,?,?,?,?) "
                "on conflict do nothing",
                records,
            )
        after = con.execute("select count(*) from prod_raw.binance_transaction_history").fetchall()[
            0
        ][0]
        con.execute("commit")
        return int(after - before)
