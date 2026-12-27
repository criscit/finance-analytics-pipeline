"""Tests for CSV export assets."""

import csv
import tempfile
from pathlib import Path
from unittest.mock import patch

import duckdb
import pytest

from orchestration.assets_export_csv import _md5, export_assets_csv_snapshot, export_csv_snapshot
from tests.constants import MD5_HASH_LENGTH, TEST_DATA_ROWS_2


class TestCSVExportUtilities:
    """Test CSV export utility functions."""

    def test_md5_hash(self) -> None:
        """Test MD5 hash calculation."""
        with tempfile.NamedTemporaryFile(mode="w", delete=False) as f:
            f.write("test content")
            temp_path = Path(f.name)

        try:
            result = _md5(temp_path)
            assert len(result) == MD5_HASH_LENGTH  # MD5 hash length
            assert result.isalnum()  # Should be alphanumeric
        finally:
            temp_path.unlink()

    def test_md5_nonexistent_file(self) -> None:
        """Test MD5 calculation on non-existent file."""
        temp_path = Path("/nonexistent/file.csv")
        with pytest.raises(FileNotFoundError):
            _md5(temp_path)


class TestCSVExportAsset:
    """Test the CSV export asset."""

    @patch.dict("os.environ", FINANCE_REPORT_START_DATE="2026-03-02")
    def test_export_csv_snapshot_success(self) -> None:
        """Test successful CSV export."""
        # Create temporary directories
        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = Path(temp_dir)
            results_dir = temp_path / "Results"
            results_dir.mkdir()

            # Create a test database with sample data
            db_file = temp_path / "test.duckdb"
            with duckdb.connect(str(db_file)) as con:
                con.execute("CREATE SCHEMA prod_integration_mart")
                con.execute(
                    "CREATE TABLE prod_integration_mart.view_transactions "
                    "(transacted_at TIMESTAMP, description VARCHAR)"
                )
                con.execute(
                    "INSERT INTO prod_integration_mart.view_transactions VALUES "
                    "('2026-03-04', 'refund'), ('2026-03-02', 'purchase'), "
                    "('2026-03-01 23:59:59', 'archived')"
                )

            with (
                patch("orchestration.assets_export_csv.DUCKDB_PATH", str(db_file)),
                patch.dict("os.environ", FINANCE_DATA_DIR_CONTAINER=str(temp_path)),
                patch(
                    "orchestration.assets_export_csv.FINANCE_HISTORY_EXPORT_TABLE",
                    "prod_integration_mart.view_transactions",
                ),
            ):
                result = export_csv_snapshot(None)

                # Check return value
                assert result.value["rows"] == TEST_DATA_ROWS_2  # type: ignore[attr-defined]
                assert "archived" not in (results_dir / "transactions.csv").read_text()
                assert "md5" in result.value  # type: ignore[attr-defined]

    @patch.dict("os.environ", FINANCE_REPORT_START_DATE="2026-01-01")
    def test_export_csv_snapshot_empty_table(self) -> None:
        """Test CSV export with empty table."""
        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = Path(temp_dir)
            results_dir = temp_path / "Results"
            results_dir.mkdir()

            # Create empty table
            db_file = temp_path / "empty.duckdb"
            with duckdb.connect(str(db_file)) as con:
                con.execute("CREATE TABLE empty_table (transacted_at TIMESTAMP)")

            with (
                patch("orchestration.assets_export_csv.DUCKDB_PATH", str(db_file)),
                patch.dict("os.environ", FINANCE_DATA_DIR_CONTAINER=str(temp_path)),
                patch(
                    "orchestration.assets_export_csv.FINANCE_HISTORY_EXPORT_TABLE", "empty_table"
                ),
            ):
                result = export_csv_snapshot(None)

                # Check return value for empty table
                assert result.value["rows"] == 0  # type: ignore[attr-defined]
                assert "md5" in result.value  # type: ignore[attr-defined]

    @patch.dict("os.environ", FINANCE_REPORT_START_DATE="2026-01-01")
    def test_export_csv_snapshot_nonexistent_table(self) -> None:
        """Test CSV export with non-existent table."""
        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = Path(temp_dir)
            results_dir = temp_path / "Results"
            results_dir.mkdir()

            with (
                patch("orchestration.assets_export_csv.DUCKDB_PATH", ":memory:"),
                patch.dict("os.environ", FINANCE_DATA_DIR_CONTAINER=str(temp_path)),
                patch(
                    "orchestration.assets_export_csv.FINANCE_HISTORY_EXPORT_TABLE",
                    "nonexistent_table",
                ),
                pytest.raises(duckdb.CatalogException),  # DuckDB will raise an error
            ):
                export_csv_snapshot(None)


@pytest.fixture
def reports_db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Run the actual CSV assets against a dedicated temporary warehouse."""
    db = tmp_path / "test.duckdb"
    monkeypatch.setenv("FINANCE_DATA_DIR_CONTAINER", str(tmp_path))
    (tmp_path / "Results").mkdir()
    monkeypatch.setenv("FINANCE_REPORT_START_DATE", "2026-01-01")
    monkeypatch.setattr("orchestration.assets_export_csv.DUCKDB_PATH", str(db))
    monkeypatch.setattr("orchestration.assets_export_csv.FINANCE_HISTORY_EXPORT_TABLE", "movements")
    monkeypatch.setattr("orchestration.assets_export_csv.FINANCE_ASSETS_EXPORT_TABLE", "balances")
    return db


def test_replace_assets_from_warehouse(reports_db: Path) -> None:
    """Replace even a legacy CSV with the exact current projection."""
    current = reports_db.parent / "Results/assets.csv"
    current.write_text("Currency,Source\nUSD,Manual\n")
    with duckdb.connect(str(reports_db)) as con:
        con.execute("create table balances as select 'EUR' as currency, 12 as amount_usd")
    for _ in range(2):
        result = export_assets_csv_snapshot(None)
        assert result.value["rows"] == 1
        assert result.value["md5"] == _md5(current)
        assert current.read_text() == "currency,amount_usd\nEUR,12\n"
    with duckdb.connect(str(reports_db)) as con:
        con.execute("delete from balances")
    export_assets_csv_snapshot(None)
    assert current.read_text() == "currency,amount_usd\n"


def test_transactions_replace_edits_and_include_backfills(reports_db: Path) -> None:
    """Rebuild the period from DuckDB, keeping duplicates and ignoring prior watermarks."""
    current = reports_db.parent / "Results/transactions.csv"
    current.write_text("DateTime,Comment\n2026-03-01,manual\n2025-03-01,old\n")
    with duckdb.connect(str(reports_db)) as con:
        con.execute("create table movements (transacted_at timestamp, description varchar)")
        con.execute(
            "insert into movements values ('2025-12-31','prior'),"
            "('2026-02-01','same'),('2026-02-01','same'),('2026-01-03','backfill')"
        )
    for _ in range(2):
        export_csv_snapshot(None)
        with current.open(newline="") as handle:
            assert list(csv.reader(handle)) == [
                ["transacted_at", "description"],
                ["2026-01-03 00:00:00", "backfill"],
                ["2026-02-01 00:00:00", "same"],
                ["2026-02-01 00:00:00", "same"],
            ]
    archive = current.parent / "Archive/2025 transactions.csv"
    assert archive.read_text() == "DateTime,Comment\n2025-03-01,old\n"


def test_annual_archive_preserves_prior_report(tmp_path: Path) -> None:
    """Archive closed years once and preserve multiline values and legacy columns."""
    from orchestration.assets_export_csv import _archive_previous_years

    current = tmp_path / "transactions.csv"
    header = ["transacted_at", "description", "comment"]
    old = ["2025-12-31 23:59:59+00", "two\nlines", "manual"]
    with current.open("w", newline="") as handle:
        csv.writer(handle).writerows(
            [header, old, ["2024-01-01", "x", ""], ["2026-01-01", "current", ""]]
        )
    for _ in range(2):
        _archive_previous_years(current, 2026)
    archive = tmp_path / "Archive"
    assert sorted(p.name for p in archive.iterdir()) == [
        "2024 transactions.csv",
        "2025 transactions.csv",
    ]
    path = archive / "2025 transactions.csv"
    with path.open(newline="") as handle:
        assert list(csv.reader(handle)) == [header, old]
    path.write_text("changed")
    with pytest.raises(FileExistsError):
        _archive_previous_years(current, 2026)
    assert path.read_text() == "changed"


def test_report_paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Host and worker point to the same folder through separate paths."""
    from src.report_paths import obsidian_dir, results_dir, snapshots_dir

    vault = tmp_path / "goals/Finance Reports/src"
    vault.mkdir(parents=True)
    monkeypatch.delenv("FINANCE_DATA_DIR_CONTAINER", raising=False)
    monkeypatch.delenv("FINANCE_OBSIDIAN_DIR", raising=False)
    monkeypatch.setenv("FINANCE_DIR_HOST", str(tmp_path))
    monkeypatch.setenv("FINANCE_OBSIDIAN_DIR_HOST", str(vault))
    assert results_dir() == tmp_path / "Results"
    assert snapshots_dir() == tmp_path / "Archive/Bank/Exports"
    assert obsidian_dir() == vault
    monkeypatch.setenv("FINANCE_OBSIDIAN_DIR", str(tmp_path / "missing"))
    with pytest.raises(FileNotFoundError):
        obsidian_dir()


def test_cleanup_preserves_annual_reports(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Rotating dated snapshots must never touch a permanent yearly report."""
    from unittest.mock import Mock

    from orchestration.assets_maintenance import _cleanup_export_directory

    monkeypatch.setenv("FINANCE_DATA_DIR_CONTAINER", str(tmp_path))
    archive = tmp_path / "Results/Archive" / "2025 transactions.csv"
    archive.parent.mkdir(parents=True)
    archive.write_text("history")
    for day in range(1, 12):
        (tmp_path / "Archive/Bank/Exports" / f"202601{day:02d}").mkdir(parents=True)
    assert _cleanup_export_directory(Mock()) == {"deleted_count": 1, "kept_count": 10}
    assert archive.read_text() == "history"
