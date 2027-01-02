"""Tests for ingestion assets and utilities."""

import hashlib
import tempfile
from pathlib import Path
from typing import Any
from unittest.mock import patch

import duckdb
import pytest
from dagster import build_asset_context

# Import here to avoid circular import issues
try:
    from orchestration.assets_ingest import ingest_bank
    from src.utils import (
        extract_table_name_from_dir as _extract_table_name_from_dir,
    )
    from src.utils import (
        is_file_stable as _stable,
    )
    from src.utils import (
        md5_hash as _md5,
    )
    from src.utils import (
        qident,
    )

    # These functions are used internally but not exported
    def qtable(schema: str, table: str) -> str:
        """Helper for table quoting."""
        return f'"{schema}"."{table}"'

    def build_load_key_expr(columns: list[str]) -> str:
        """Build a load key expression from columns."""
        col_exprs = [f"coalesce(cast(\"{c}\" as varchar), '__NULL__')" for c in columns]
        concat_expr = " || '|' || ".join([f"length({e}) || ':' || {e}" for e in col_exprs])
        return f"md5({concat_expr})"

    def _file_columns(con: Any, file_path: Path) -> list[str]:
        """Get columns from a file."""
        try:
            result = con.execute(f"SELECT * FROM read_csv('{file_path}', AUTO_DETECT=TRUE) LIMIT 0")
            return [desc[0] for desc in result.description]
        except Exception:
            return []

except ImportError:
    # Skip tests if module not available
    pytest.skip("orchestration module not available", allow_module_level=True)


def test_ozon_uses_only_marketplace(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Only the marketplace asset may process Ozon Bank transactions."""
    from dataclasses import replace
    from unittest.mock import MagicMock

    from orchestration.assets_ingest import BANK_CONFIG, MARKETPLACE_CONFIG
    from src.ingestion import IngestionContext, run_ingestion

    monkeypatch.setenv("DATA_CONTRACTS_PATH", str(Path("data/contracts").resolve()))
    context = IngestionContext(str(tmp_path / "test.duckdb"), tmp_path, stability_seconds=0)
    for config in (BANK_CONFIG, MARKETPLACE_CONFIG):
        root = tmp_path / "To Parse" / config.name
        folder = root / "Ozon" / "transactions"
        folder.mkdir(parents=True)
        (folder / "ozon.csv").write_text("legacy")
        with patch("src.ingestion.service._process_table_files", return_value=(1, 0, 0, 0)) as load:
            result = run_ingestion(replace(config, root_path=root), context, MagicMock())
            if config is BANK_CONFIG:
                load.assert_not_called()
                assert result["skipped"] == 1
            else:
                load.assert_called_once()
                assert load.call_args.args[2] == folder
                assert result["ingested"] == 1


class TestUtilityFunctions:
    """Test utility functions for ingestion."""

    def test_qident(self) -> None:
        """Test identifier quoting."""
        assert qident("simple_name") == '"simple_name"'
        assert qident('name with "quotes"') == '"name with ""quotes"""'
        assert qident("") == '""'

    def test_qtable(self) -> None:
        """Test table name quoting."""
        assert qtable("schema", "table") == '"schema"."table"'
        assert qtable("my_schema", "my_table") == '"my_schema"."my_table"'

    def test_md5(self) -> None:
        """Test MD5 hash calculation."""
        with tempfile.NamedTemporaryFile(mode="w", delete=False) as f:
            f.write("test content")
            temp_path = Path(f.name)

        try:
            result = _md5(temp_path)
            expected = hashlib.md5(b"test content").hexdigest()
            assert result == expected
        finally:
            temp_path.unlink()

    def test_stable_file(self) -> None:
        """Test file stability check."""
        with tempfile.NamedTemporaryFile(mode="w", delete=False) as f:
            f.write("test content")
            temp_path = Path(f.name)

        try:
            # File should be stable after writing
            assert _stable(temp_path) is True
        finally:
            temp_path.unlink()

    def test_stable_nonexistent_file(self) -> None:
        """Test stability check on non-existent file."""
        temp_path = Path("/nonexistent/file.csv")
        assert _stable(temp_path) is False

    def test_extract_table_name_from_dir(self) -> None:
        """Test table name extraction from directory path."""
        base_path = Path("/base/path")
        test_cases = [
            (base_path / "T-Bank" / "transactions", "t_bank_transactions"),
            (base_path / "My-Bank" / "cards", "my_bank_cards"),
            (base_path / "Bank-Name" / "loans", "bank_name_loans"),
            (base_path / "Test@Bank" / "data", "test_bank_data"),
        ]

        for dir_path, expected in test_cases:
            result = _extract_table_name_from_dir(dir_path, base_path)
            assert result == expected

    def test_build_load_key_expr(self) -> None:
        """Test load key expression building."""
        columns = ["col1", "col2", "col3"]
        result = build_load_key_expr(columns)

        # Should contain MD5 function
        assert "md5(" in result
        # Should contain all columns
        for col in columns:
            assert f'"{col}"' in result
        # Should contain coalesce for NULL handling
        assert "coalesce" in result
        # Should contain length prefixing
        assert "length(" in result


class TestFileColumns:
    """Test file column detection."""

    def test_file_columns_csv(self) -> None:
        """Test column detection from CSV file."""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False) as f:
            f.write("col1,col2,col3\nvalue1,value2,value3")
            temp_path = Path(f.name)

        try:
            with duckdb.connect() as con:
                columns = _file_columns(con, temp_path)
                assert columns == ["col1", "col2", "col3"]
        finally:
            temp_path.unlink()

    def test_file_columns_empty_csv(self) -> None:
        """Test column detection from empty CSV."""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False) as f:
            f.write("")
            temp_path = Path(f.name)

        try:
            with duckdb.connect() as con:
                columns = _file_columns(con, temp_path)
                # DuckDB now returns ['column0'] for empty files instead of []
                assert columns in ([], ["column0"])
        finally:
            temp_path.unlink()


class TestIngestionAsset:
    """Test the main ingestion asset."""

    def test_ingest_bank_no_input_path(self, tmp_path: Path) -> None:
        """Test ingestion when input path doesn't exist."""
        from src.ingestion.service import IngestionContext, IngestionSourceConfig

        fake_path = tmp_path / "To Parse" / "Bank"
        test_context = IngestionContext(
            duckdb_path=str(tmp_path / "test.duckdb"),
            finance_data_root=fake_path.parent,
            stability_seconds=0,
        )
        test_config = IngestionSourceConfig(
            name="test_bank",
            root_path=fake_path,
            source_label="source",
            leaf_label="data_type",
            structure_hint="Bank/{source}/<transaction_type>/",
            leaf_options_factory=lambda p: type(
                "opts", (), {"latest_only": False, "merge_pending": False}
            )(),
        )

        with (
            patch("orchestration.assets_ingest.INGESTION_CONTEXT", test_context),
            patch("orchestration.assets_ingest.BANK_CONFIG", test_config),
            build_asset_context() as context,
        ):
            result = ingest_bank(context)
            assert fake_path.is_dir()
            assert result.value["ingested"] == 0
            assert result.value["errors"] == 0

    def test_ingest_bank_success(self) -> None:
        """Test successful ingestion."""
        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = Path(temp_dir)

            # Create test directory structure
            input_path = temp_path / "To Parse" / "Bank"
            input_path.mkdir(parents=True)

            bank_dir = input_path / "T-Bank" / "transactions"
            bank_dir.mkdir(parents=True)

            # Create temporary database
            db_path = temp_path / "test.duckdb"

            # Need to import to create patched configs
            from src.ingestion.service import IngestionContext, IngestionSourceConfig

            test_context = IngestionContext(
                duckdb_path=str(db_path),
                finance_data_root=input_path.parent,
                stability_seconds=0,
            )
            test_config = IngestionSourceConfig(
                name="test_bank",
                root_path=input_path,
                source_label="source",
                leaf_label="data_type",
                structure_hint="Bank/{source}/<transaction_type>/",
                leaf_options_factory=lambda p: type(
                    "opts", (), {"latest_only": False, "merge_pending": False}
                )(),
            )

            with (
                patch("orchestration.assets_ingest.INGESTION_CONTEXT", test_context),
                patch("orchestration.assets_ingest.BANK_CONFIG", test_config),
                build_asset_context() as context,
            ):
                result = ingest_bank(context)

                assert result.value["ingested"] == 0  # type: ignore[attr-defined]
                assert result.value["skipped"] == 0  # type: ignore[attr-defined]
