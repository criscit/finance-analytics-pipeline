# file: orchestration/dagster_project/src/assets_export_csv.py
import csv
import datetime
import hashlib
import json
import os
import shutil
from collections import defaultdict
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any

import duckdb
from dagster import AssetExecutionContext, MetadataValue, Output, asset

from src.duckdb_utils import report_date_filter, report_start_date
from src.report_paths import results_dir, snapshots_dir

DUCKDB_PATH = os.getenv("DUCKDB_PATH", "/app/data/warehouse/analytics.duckdb")
FINANCE_HISTORY_EXPORT_TABLE = os.getenv(
    "FINANCE_HISTORY_EXPORT_TABLE", "prod_integration_mart.view_transactions"
)
FINANCE_ASSETS_EXPORT_TABLE = os.getenv(
    "FINANCE_ASSETS_EXPORT_TABLE", "prod_integration_mart.view_assets"
)


def _md5(path: Path) -> str:
    h = hashlib.md5()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _archive_previous_years(current: Path, first_year: int) -> None:
    """Preserve rows from the outgoing report, including legacy schemas and comments."""
    if not current.exists():
        return
    years: dict[int, list[list[str]]] = defaultdict(list)
    with current.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.reader(source, strict=True)
        header = next(reader)
        timestamp = header.index("DateTime" if "DateTime" in header else "transacted_at")
        for row in reader:
            year = datetime.datetime.fromisoformat(row[timestamp]).year
            if year < first_year:
                years[year].append(row)

    for year, rows in years.items():
        archive = current.parent / "Archive" / f"{year} transactions.csv"
        archive.parent.mkdir(exist_ok=True)
        if archive.exists():
            with archive.open(encoding="utf-8-sig", newline="") as existing:
                if list(csv.reader(existing)) != [header, *rows]:
                    raise FileExistsError(f"Different annual archive already exists: {archive}")
            continue
        with archive.open("x", encoding="utf-8", newline="") as target:
            writer = csv.writer(target)
            writer.writerow(header)
            writer.writerows(rows)


def _write_snapshot(snapshot: Path, query: str) -> int:
    """Write all selected rows with the integration view's column names."""
    with duckdb.connect(DUCKDB_PATH, read_only=True) as con:
        result = con.execute(query)
        with snapshot.open("x", encoding="utf-8", newline="") as target:
            writer = csv.writer(target)
            writer.writerow(field[0] for field in result.description)
            count = 0
            while rows := result.fetchmany(4096):
                writer.writerows(rows)
                count += len(rows)
    return count


def _publish(snapshot: Path, current: Path) -> None:
    """Replace the live report only after the new copy passes verification."""
    with NamedTemporaryFile(dir=current.parent, delete=False) as handle:
        temporary = Path(handle.name)
    try:
        shutil.copyfile(snapshot, temporary)
        if _md5(temporary) != _md5(snapshot):
            raise OSError(f"CSV checksum mismatch: {current}")
        temporary.replace(current)
    finally:
        temporary.unlink(missing_ok=True)


def _export_table_snapshot(
    context: AssetExecutionContext,
    *,
    export_table: str,
    results_filename: str,
    snapshot_label: str,
    order_by: str | None = None,
) -> Output[dict[str, Any]]:
    """Publish a verified warehouse report and its timestamped snapshot."""
    now = datetime.datetime.now(datetime.UTC)
    date_folder = now.strftime("%Y%m%d")
    timestamp = now.strftime("%Y%m%d_%H%M%S_%f")

    table_name = export_table.replace(".", "_")
    reports = results_dir()
    reports.mkdir(exist_ok=True)
    date_dir = snapshots_dir() / date_folder
    date_dir.mkdir(parents=True, exist_ok=True)

    csv_filename = f"{table_name}_{timestamp}.csv"
    manifest_filename = f"{table_name}_manifest_{timestamp}.json"

    csv_path = date_dir / csv_filename
    manifest_path = date_dir / manifest_filename

    results_path = reports / results_filename

    context.log.info(
        "Exporting %s snapshot from %s (order by %s)",
        snapshot_label,
        export_table,
        order_by or "N/A",
    )
    order_clause = f" order by {order_by}" if order_by else ""
    predicate = report_date_filter() if snapshot_label == "transactions" else ""
    projection = "columns(c -> c != 'movement_id')" if snapshot_label == "transactions" else "*"
    export_query = f"select {projection} from {export_table}{predicate}{order_clause}"
    original = _md5(results_path) if results_path.exists() else None
    row_count = _write_snapshot(csv_path, export_query)
    if snapshot_label == "transactions":
        _archive_previous_years(results_path, report_start_date().year)
    if (_md5(results_path) if results_path.exists() else None) != original:
        raise RuntimeError(f"Report changed during export: {results_path}")

    checksum = _md5(csv_path)
    if original != checksum:
        _publish(csv_path, results_path)
    results_checksum = _md5(results_path)
    if results_checksum != checksum:
        raise OSError(f"Published CSV checksum mismatch: {results_path}")

    meta = {
        "table": export_table,
        "csv_path": str(csv_path),
        "results_path": str(results_path),
        "row_count": row_count,
        "md5": checksum,
        "results_md5": results_checksum,
        "created_at_utc": now.isoformat(timespec="seconds") + "Z",
        "date_folder": date_folder,
        "timestamp": timestamp,
        "snapshot_label": snapshot_label,
    }

    with manifest_path.open("w", encoding="utf-8") as f:
        json.dump(meta, f, indent=2)

    return Output(
        value={
            "rows": row_count,
            "md5": checksum,
            "results_md5": results_checksum,
            "timestamp": timestamp,
            "snapshot_label": snapshot_label,
        },
        metadata={
            "csv": MetadataValue.path(str(csv_path)),
            "results": MetadataValue.path(str(results_path)),
            "manifest": MetadataValue.path(str(manifest_path)),
            "row_count": row_count,
            "md5": checksum,
            "results_md5": results_checksum,
            "date_folder": date_folder,
            "timestamp": timestamp,
            "snapshot_label": snapshot_label,
        },
    )


@asset(deps=["build_imart_models"])
def export_csv_snapshot(context: AssetExecutionContext) -> Output[dict[str, Any]]:
    """Historical transactions export."""
    return _export_table_snapshot(
        context,
        export_table=FINANCE_HISTORY_EXPORT_TABLE,
        results_filename="transactions.csv",
        snapshot_label="transactions",
        order_by="transacted_at",
    )


@asset(deps=["build_imart_models"])
def export_assets_csv_snapshot(context: AssetExecutionContext) -> Output[dict[str, Any]]:
    """Assets snapshot export."""
    return _export_table_snapshot(
        context,
        export_table=FINANCE_ASSETS_EXPORT_TABLE,
        results_filename="assets.csv",
        snapshot_label="assets",
        order_by="all",
    )
