"""Collect complete marketplace snapshots before the monthly ingestion chain."""

import csv
import io
import json
import os
import re
import socket
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import duckdb
import pandas as pd
from dagster import AssetExecutionContext, Failure, Output, asset

from src.datacontract_io.contracts import DataContract
from src.datacontract_io.paths import resolve_contract_path
from src.ingestion.service import validate_marketplace_snapshot

from .assets_ingest import DUCKDB_PATH, FINANCE_DATA_DIR_CONTAINER

SOCKET_PATH = Path(os.getenv("DAGSTER_HOME_PATH", "data/dagster_home")) / "fetch.sock"
SOURCES = {"wb": "WB", "ozon": "Ozon"}


def _request_files() -> dict[str, str]:
    with socket.socket(socket.AF_UNIX) as client:
        client.settimeout(46 * 60)
        client.connect(str(SOCKET_PATH))
        client.sendall(b"scrape\n")
        with client.makefile("rb") as stream:
            response = stream.readline(1024)
    if not response:
        raise Failure("Host scrape failed. Check the finance-marketplace service journal.")
    files = json.loads(response)
    if not isinstance(files, dict) or files.keys() != SOURCES.keys():
        raise Failure("Expected both WB and Ozon snapshots")
    for key, name in files.items():
        if not isinstance(name, str) or not re.fullmatch(
            rf"{key}_[0-9]{{8}}_[0-9]{{6}}\.csv", name
        ):
            raise Failure(f"Unexpected {key} snapshot filename")
    return files


def _retain_wb_splits(con: duckdb.DuckDBPyConnection, rows: list[dict[str, str]]) -> None:
    """Keep verified wallet contributions when WB reissues a full-price subscription."""
    if not con.execute(
        "select 1 from information_schema.tables "
        "where table_schema='prod_raw' and table_name='wb_transactions'"
    ).fetchone():
        return
    splits = con.execute(
        """
        select receipt_url, transaction_dttm, item_amt_rub, order_amt_rub, cash_flow_rub
        from prod_raw.wb_transactions
        where type = 'Подписка ВБ Клуба' and receipt_url is not null
          and -order_amt_rub::decimal(18,2) between 0.01 and item_amt_rub::decimal(18,2) - 0.01
          and order_amt_rub::decimal(18,2) = cash_flow_rub::decimal(18,2)
        """
    ).fetchall()
    for url, timestamp, total, debit, flow in splits:
        for row in rows:
            if (
                row["type"] == "Подписка ВБ Клуба"
                and row["receipt_url"] == url
                and row["transaction_dttm"] == timestamp
                and Decimal(row["item_amt_rub"]) == Decimal(total)
                and Decimal(row["order_amt_rub"]) == -Decimal(total)
            ):
                row.update(order_amt_rub=debit, cash_flow_rub=flow)


def _prepare_snapshot(con: duckdb.DuckDBPyConnection, key: str, source: Path) -> tuple[bytes, int]:
    table = f"{key}_transactions"
    contract = DataContract.from_yaml(resolve_contract_path(table))
    with source.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        if reader.fieldnames != contract.expected_columns():
            raise Failure(f"Unexpected {key} CSV header")
        rows = list(reader)
    if not rows or any(not row[c.name] for row in rows for c in contract.columns if not c.nullable):
        raise Failure(f"Missing required {key} data")
    if key == "wb":
        _retain_wb_splits(con, rows)
    validate_marketplace_snapshot(con, table, pd.DataFrame(rows).replace("", None))
    buffer = io.StringIO(newline="")
    writer = csv.DictWriter(buffer, fieldnames=contract.expected_columns())
    writer.writeheader()
    writer.writerows(rows)
    return buffer.getvalue().encode("utf-8"), len(rows)


def _stage_files(root: Path, database: str, files: dict[str, str]) -> dict[str, int]:
    pending = {}
    counts = {}
    with duckdb.connect(database, read_only=Path(database).is_file()) as con:
        for key, platform in SOURCES.items():
            relative = Path("Marketplace", platform, "transactions", files[key])
            source = root / "Scraped" / relative
            target = root / "To Parse" / relative
            pending[target], counts[key] = _prepare_snapshot(con, key, source)

    # Both files must pass validation before either becomes visible to ingestion.
    for target, payload in pending.items():
        target.parent.mkdir(parents=True, exist_ok=True)
        temporary = target.with_suffix(f".{uuid4().hex}.tmp")
        try:
            temporary.write_bytes(payload)
            if temporary.read_bytes() != payload:
                raise Failure(f"Snapshot verification failed for {target.name}")
            temporary.replace(target)
        finally:
            temporary.unlink(missing_ok=True)
    return counts


@asset
def scrape_marketplaces(context: AssetExecutionContext) -> Output[dict[str, int]]:
    """Run the desktop collectors and prepare both validated CSVs for ingest_marketplace."""
    context.log.info("Starting WB then Ozon. Complete any sign-in prompts in desktop Chrome.")
    try:
        files = _request_files()
    except OSError as exc:
        raise Failure(
            "Cannot reach desktop scraper. Check make install-marketplace-socket."
        ) from exc
    counts = _stage_files(FINANCE_DATA_DIR_CONTAINER, DUCKDB_PATH, files)
    return Output(counts, metadata=counts)
