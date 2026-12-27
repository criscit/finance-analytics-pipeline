"""Load a complete, validated FNS item snapshot and retain its fiscal source."""

import csv
import os
from pathlib import Path

import duckdb
import pandas as pd

from src.datacontract_io.contracts import DataContract
from src.datacontract_io.paths import resolve_contract_path
from src.datacontract_io.readers import make_reader
from src.datacontract_io.writers import RawParquetWriter
from src.duckdb_utils import ensure_meta_schema, ingest_parquet_to_duckdb
from src.utils import md5_hash, utc_now_str


def validate_snapshot(
    con: duckdb.DuckDBPyConnection, incoming: pd.DataFrame, allowed: dict[str, str]
) -> None:
    """Reject incomplete receipts and out-of-scope sellers before replacement."""
    required = [
        "inn",
        "seller",
        "fiscal_drive",
        "document",
        "line",
        "receipt_time",
        "receipt_total",
        "amount",
        "operation",
    ]
    if incoming.empty or incoming[required].isna().any().any():
        raise ValueError("Missing required FNS fields")
    if not incoming["inn"].map(allowed).eq(incoming["seller"]).all():
        raise ValueError("Unexpected FNS seller")
    invalid = con.execute(
        """
        select 1 from incoming
        group by fiscal_drive, document
        having min(receipt_time::timestamp) < timestamp '2026-01-01'
            or count(distinct line::int) <> count(*)
            or min(line::int) <> 1 or max(line::int) <> count(*)
            or count(distinct receipt_total::decimal(18,2)) <> 1
            or sum(amount::decimal(18,2)) <> max(receipt_total::decimal(18,2))
        limit 1
        """
    ).fetchone()
    if invalid:
        raise ValueError("Incomplete or inconsistent FNS receipt")


def load_fns(root: Path, database: str, config: Path) -> None:
    """Replace raw and update the ledger in one transaction after validation."""
    source = root / "Scraped/FNS/items.csv"
    contract = DataContract.from_yaml(resolve_contract_path("fns_items"))
    with config.open(encoding="utf-8-sig") as file:
        allowed = {r["inn"].strip(): r["seller"].strip() for r in csv.DictReader(file)}
    digest = md5_hash(source)
    with source.open(encoding="utf-8-sig", newline="") as file:
        if next(csv.reader(file)) != contract.expected_columns():
            raise ValueError("Invalid FNS header")
    frame = make_reader(contract).read(str(source))
    with duckdb.connect(database) as con:
        validate_snapshot(con, frame, allowed)
        ensure_meta_schema(con)
        latest = con.execute(
            "select md5 from prod_meta.ingest_ledger where table_nm='fns_items' "
            "order by processed_at desc limit 1"
        ).fetchone()
        if (
            latest
            and latest[0] == digest
            and con.execute(
                "select 1 from information_schema.tables where table_schema='prod_raw' "
                "and table_name='fns_items'"
            ).fetchone()
        ):
            return
        archive = root / "Archive/Receipts/FNS/items" / f"{digest}.csv"
        archive.parent.mkdir(parents=True, exist_ok=True)
        if not archive.exists():
            archive.write_bytes(source.read_bytes())
        if md5_hash(archive) != digest or md5_hash(source) != digest:
            raise ValueError("FNS snapshot changed during staging")
        parquet = RawParquetWriter(contract).write(frame, md5_hash=digest, coerce_schema=False)
        con.execute("begin")
        con.execute("drop table if exists prod_raw.fns_items")
        ingest_parquet_to_duckdb(con, "prod_raw", "fns_items", parquet)
        con.execute(
            """insert into prod_meta.ingest_ledger
            (source_system_nm, table_nm, file_path, file_size, md5, processed_at, archived_at)
            values ('FNS', 'fns_items', ?, ?, ?, ?, ?)""",
            [
                archive.relative_to(root).as_posix(),
                archive.stat().st_size,
                digest,
                utc_now_str(),
                utc_now_str(),
            ],
        )
        con.execute("commit")


if __name__ == "__main__":
    load_fns(
        Path(os.environ["FINANCE_DATA_DIR_CONTAINER"]),
        os.environ["DUCKDB_PATH"],
        Path("/app/data/fns_sellers.csv"),
    )
