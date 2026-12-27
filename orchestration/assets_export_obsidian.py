"""Mirror the two report tabs to the goals vault using read-only Sheets access."""

import csv
import os
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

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


def _write_tab(path: Path, rows: list[list[Any]]) -> None:
    """Preserve sheet order, precision, blank cells and the report's ISO timestamps."""
    if not rows or not rows[0]:
        raise ValueError(f"Missing sheet header for {path.name}")
    width = max(map(len, rows))
    date_index = rows[0].index("DateTime") if "DateTime" in rows[0] else None
    with path.open("x", encoding="utf-8", newline="") as output:
        writer = csv.writer(output)
        for index, values in enumerate(rows):
            row = values + [""] * (width - len(values))
            if index == 0:
                # Dataview splits even quoted header fields at commas.
                row = [str(label).replace(",", "") for label in row]
            elif date_index is not None and isinstance(row[date_index], int | float):
                seconds = round(row[date_index] * 86400)
                row[date_index] = datetime(1899, 12, 30) + timedelta(seconds=seconds)
            writer.writerow(row)


@asset(deps=["export_assets_to_google_sheets", "export_to_google_sheets"])
def export_obsidian(context: AssetExecutionContext) -> Output[dict[str, int]]:
    """Replace both vault CSVs from Sheets without reading DuckDB or previous CSVs."""
    destination = obsidian_dir()
    tabs = {
        "assets.csv": os.getenv("FINANCE_ASSETS_GOOGLE_SHEET_NAME", "Assets"),
        "transactions.csv": os.getenv("FINANCE_HISTORY_GOOGLE_SHEET_NAME", "Spendings"),
    }
    data = _read_tabs(list(tabs.values()))
    counts = {}
    with TemporaryDirectory(dir=destination) as folder:
        for name, rows in zip(tabs, data, strict=True):
            _write_tab(Path(folder) / name, rows)
            counts[name] = len(rows) - 1
        for name in tabs:
            (Path(folder) / name).replace(destination / name)
            context.log.info("Copied %s rows from %s to %s", counts[name], tabs[name], name)
    return Output(counts, metadata=counts)
