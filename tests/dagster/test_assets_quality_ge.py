"""Tests for Great Expectations quality assets."""

from typing import Any
from unittest.mock import patch

from dagster import build_asset_context

from orchestration.assets_quality_ge import run_ge_raw_checkpoints


class TestGreatExpectationsAsset:
    """Test the Great Expectations quality asset."""

    @patch("orchestration.assets_quality_ge._run_checkpoint")
    @patch("src.duckdb_utils.get_recently_ingested_tables")
    def test_run_ge_raw_checkpoints_success(
        self, mock_get_tables: Any, mock_run_checkpoint: Any
    ) -> None:
        """Test successful GE checkpoint run."""
        # Mock recently ingested tables
        mock_get_tables.return_value = {
            "tables_to_process": [{"table_nm": "test_table", "selector_nm": "run_test_table"}]
        }

        # Mock successful checkpoint run
        mock_run_checkpoint.return_value = {
            "success": True,
            "checkpoint_name": "check_raw",
            "validation_count": 5,
        }

        with build_asset_context() as context:
            result = run_ge_raw_checkpoints(context)
        mock_run_checkpoint.assert_called_once_with("check_raw", filter_tables={"test_table"})

        # Should return success
        assert result.value["status"] == "success"  # type: ignore[attr-defined]
        assert result.value["checkpoint"] == "check_raw"  # type: ignore[attr-defined]

    @patch("orchestration.assets_quality_ge._run_checkpoint")
    @patch("src.duckdb_utils.get_recently_ingested_tables")
    def test_run_ge_checkpoints_logging(
        self, mock_get_tables: Any, mock_run_checkpoint: Any
    ) -> None:
        """Test that GE checkpoint logs appropriately."""
        # Mock recently ingested tables
        mock_get_tables.return_value = {
            "tables_to_process": [{"table_nm": "test_table", "selector_nm": "run_test_table"}]
        }

        # Mock successful checkpoint run
        mock_run_checkpoint.return_value = {
            "success": True,
            "checkpoint_name": "check_raw",
            "validation_count": 5,
        }

        with build_asset_context() as context, patch.object(context.log, "info") as info:
            run_ge_raw_checkpoints(context)
            info.assert_any_call("Raw table GE checkpoint completed successfully")

    @patch("orchestration.assets_quality_ge._run_checkpoint")
    @patch("src.duckdb_utils.get_recently_ingested_tables")
    def test_run_ge_checkpoints_metadata(
        self, mock_get_tables: Any, mock_run_checkpoint: Any
    ) -> None:
        """Test GE checkpoint metadata structure."""
        # Mock recently ingested tables
        mock_get_tables.return_value = {
            "tables_to_process": [{"table_nm": "test_table", "selector_nm": "run_test_table"}]
        }

        # Mock successful checkpoint run
        mock_run_checkpoint.return_value = {
            "success": True,
            "checkpoint_name": "check_raw",
            "validation_count": 5,
        }

        with build_asset_context() as context:
            result = run_ge_raw_checkpoints(context)
        assert result.metadata["validation_count"].value == 5

        # Check metadata structure
        assert "status" in result.metadata  # type: ignore[attr-defined]
        assert "checkpoint" in result.metadata  # type: ignore[attr-defined]
        # Metadata values are MetadataValue objects, not raw strings
        from dagster import MetadataValue

        assert isinstance(result.metadata["status"], MetadataValue)  # type: ignore[attr-defined]
        assert isinstance(result.metadata["checkpoint"], MetadataValue)  # type: ignore[attr-defined]
