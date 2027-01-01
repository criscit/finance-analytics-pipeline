"""Publish the two Sheets reports and the DuckDB P&L events to the goals vault."""

import csv
import os
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from zoneinfo import ZoneInfo

import duckdb
from dagster import AssetExecutionContext, Output, asset
from google.oauth2.service_account import Credentials
from googleapiclient.discovery import build

from src.report_paths import obsidian_dir


def _read_tabs(titles: list[str]) -> list[list[list[Any]]]:
    """Fetch both complete tabs together, including evaluated formula values."""
    credentials = Credentials.from_service_account_file(  # type: ignore[no-untyped-call]
        os.environ["GOOGLE_SA_JSON_PATH"],
        scopes=["https://www.googleapis.com/auth/spreadsheets.readonly"],
    )
    ranges = ["'" + title.replace("'", "''") + "'" for title in titles]
    with build("sheets", "v4", credentials=credentials) as service:
        response = (
            service.spreadsheets()
            .values()
            .batchGet(
                spreadsheetId=os.environ["FINANCE_GOOGLE_SPREADSHEET_ID"],
                ranges=ranges,
                valueRenderOption="UNFORMATTED_VALUE",
                dateTimeRenderOption="SERIAL_NUMBER",
            )
            .execute(num_retries=3)
        )
    return [tab.get("values", []) for tab in response["valueRanges"]]


def _sheet_time(value: Any) -> datetime:
    """Read a Sheets serial date or an ISO wall time."""
    if isinstance(value, int | float):
        return datetime(1899, 12, 30) + timedelta(seconds=round(value * 86400))
    return datetime.fromisoformat(str(value))


def _report_year() -> int:
    return datetime.now(ZoneInfo("Europe/Moscow")).year


def _annual_tabs(rows: list[list[Any]], year: int) -> dict[str, list[list[Any]]]:
    """Split Spendings by local calendar year, preserving row order and edits."""
    if not rows or "DateTime" not in rows[0]:
        raise ValueError("Missing Spendings DateTime header")
    index = rows[0].index("DateTime")
    buckets = {year: [rows[0]], year - 1: [rows[0]]}
    for row in rows[1:]:
        if not any(value is not None and str(value).strip() for value in row):
            continue
        stamp = _sheet_time(row[index])
        if stamp.year in buckets:
            buckets[stamp.year].append(row)
    if all(len(group) == 1 for group in buckets.values()):
        raise ValueError("No current or previous year transactions in Spendings")
    result = {"current_year_transactions.csv": buckets[year]}
    # A shortened Sheets history must not erase the previous year's archive.
    if len(buckets[year - 1]) > 1:
        result["previous_year_transactions.csv"] = buckets[year - 1]
    return result


def _write_tab(path: Path, rows: list[list[Any]]) -> int:
    """Write populated sheet rows and return the record count."""
    if not rows or not rows[0]:
        raise ValueError(f"Missing sheet header for {path.name}")
    count = 0
    width = max(map(len, rows))
    date_index = rows[0].index("DateTime") if "DateTime" in rows[0] else None
    with path.open("x", encoding="utf-8", newline="") as output:
        writer = csv.writer(output)
        for index, values in enumerate(rows):
            if index and not any(value is not None and str(value).strip() for value in values):
                continue
            row = values + [""] * (width - len(values))
            if index == 0:
                # Dataview splits even quoted header fields at commas.
                row = [str(label).replace(",", "") for label in row]
            elif date_index is not None and isinstance(row[date_index], int | float):
                row[date_index] = _sheet_time(row[date_index])
            writer.writerow(row)
            count += 1
    return count - 1


def _write_pnl_events(path: Path) -> int:
    """Export the instrument ledger with blank cells for unavailable results."""
    database = os.getenv("DUCKDB_PATH", "/app/data/warehouse/analytics.duckdb")
    query = (
        "select * exclude (event_id) from prod_integration_mart.view_pnl_events "
        "order by transacted_at desc, portfolio, instrument, seq desc"
    )
    with duckdb.connect(database, read_only=True) as con:
        result = con.execute(query)
        with path.open("x", encoding="utf-8", newline="") as output:
            writer = csv.writer(output)
            writer.writerow([column[0] for column in result.description])
            records = result.fetchall()
            writer.writerows(records)
    return len(records)


@asset(deps=["export_assets_to_google_sheets", "export_to_google_sheets"])
def export_obsidian(context: AssetExecutionContext) -> Output[dict[str, int]]:
    """Stage all reports before replacing any vault files."""
    destination = obsidian_dir()
    assets_title = os.getenv("FINANCE_ASSETS_GOOGLE_SHEET_NAME", "Assets")
    history_title = os.getenv("FINANCE_HISTORY_GOOGLE_SHEET_NAME", "Spendings")
    assets, history = _read_tabs([assets_title, history_title])
    data = {"assets.csv": assets, **_annual_tabs(history, _report_year())}
    counts = {}
    with TemporaryDirectory(dir=destination) as folder:
        for name, rows in data.items():
            counts[name] = _write_tab(Path(folder) / name, rows)
        counts["pnl_events.csv"] = _write_pnl_events(Path(folder) / "pnl_events.csv")
        for name in counts:
            (Path(folder) / name).replace(destination / name)
            context.log.info(
                "Copied %s rows from %s to %s",
                counts[name],
                {"assets.csv": assets_title, "pnl_events.csv": "view_pnl_events"}.get(
                    name, history_title
                ),
                name,
            )
    return Output(counts, metadata=counts)
