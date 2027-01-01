"""Verify the monthly scrape dependency and snapshot handoff."""

import csv
from pathlib import Path
from unittest.mock import MagicMock, patch

import duckdb
import pytest
from dagster import Failure

from orchestration.assets_scrape import _request_files, _stage_files
from orchestration.repo import defs
from src.datacontract_io.contracts import DataContract

FILES = {"wb": "wb_20261226_100000.csv", "ozon": "ozon_20261226_100001.csv"}


def test_scrape_only_precedes_monthly_ingestion() -> None:
    """A manual build must still work without Chrome."""
    monthly = defs.get_job_def("monthly_full_pipeline")
    order = [node.name for node in monthly.graph.nodes_in_topological_order]
    assert order[:5] == [
        "scrape_marketplaces",
        "ingest_t_invest",
        "ingest_crypto",
        "ingest_marketplace",
        "ingest_bank",
    ]
    assert (
        "scrape_marketplaces"
        not in defs.get_job_def("build_finance_data_pipeline").graph.node_names()
    )


@pytest.mark.parametrize("reply", [b"", b"{}", b'{"wb":"../bad.csv","ozon":"bad.csv"}'])
def test_failed_host_response(reply: bytes) -> None:
    """A failed request cannot fall back to a stale export."""
    stream = MagicMock()
    stream.readline.return_value = reply
    with patch("orchestration.assets_scrape.socket.socket") as sock:
        client = sock.return_value.__enter__.return_value
        client.makefile.return_value.__enter__.return_value = stream
        with pytest.raises(Failure):
            _request_files()


def test_validate_pair_before_staging(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """An incomplete second file blocks both. Preserve prior split wallet debits."""
    monkeypatch.setenv("DATA_CONTRACTS_PATH", "data/contracts")
    db = str(tmp_path / "example.duckdb")
    with duckdb.connect(db) as con:
        con.execute("create schema prod_raw")
        con.execute(
            """create table prod_raw.wb_transactions as
            select 'receipt' receipt_url, '2026-01-01 10:00:00' transaction_dttm,
            '199' item_amt_rub, '-11' order_amt_rub, '-11' cash_flow_rub,
            'Подписка ВБ Клуба' as type, null::varchar op_id, '1' order_item_num"""
        )
    for key, platform in [("wb", "WB"), ("ozon", "Ozon")]:
        contract = DataContract.from_yaml(f"data/contracts/{key}_transactions.yaml")
        source = tmp_path / "Scraped/Marketplace" / platform / "transactions" / FILES[key]
        source.parent.mkdir(parents=True)
        row = dict.fromkeys(contract.expected_columns(), "")
        row.update(
            transaction_dttm="2026-01-01 10:00:00", order_amt_rub="-199", cash_flow_rub="-199"
        )
        if key == "wb":
            row.update(
                type="Подписка ВБ Клуба",
                receipt_url="receipt",
                item_amt_rub="199",
                order_item_num="1",
            )
        else:
            row["operation_id"] = "credit-id"
        with source.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=contract.expected_columns())
            writer.writeheader()
            if key == "ozon":
                handle.flush()
                with pytest.raises(Failure):
                    _stage_files(tmp_path, db, FILES)
                assert not (tmp_path / "To Parse").exists()
            writer.writerow(row)
    assert _stage_files(tmp_path, db, FILES) == {"wb": 1, "ozon": 1}
    with (tmp_path / "To Parse/Marketplace/WB/transactions" / FILES["wb"]).open(
        encoding="utf-8"
    ) as f:
        saved = next(csv.DictReader(f))
        assert saved["cash_flow_rub"] == saved["order_amt_rub"] == "-11"
        assert saved["item_amt_rub"] == "199"
