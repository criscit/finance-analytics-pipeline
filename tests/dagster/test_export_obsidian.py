"""Exercise the Sheets mirror separately from DuckDB publishing."""

import csv
from pathlib import Path
from unittest.mock import patch

import duckdb
import pytest

from orchestration.assets_export_obsidian import _annual_tabs, _write_tab, export_obsidian
from orchestration.repo import defs


def test_dataview_headers(tmp_path: Path) -> None:
    """Strip every header comma while keeping CSV quoting and the original sheet data."""
    header = [
        "Amount, RUB",
        "Amount, USD",
        "Amount, Currency",
        "Executed Rate, RUB",
        "Close Rate, USD",
        "APY, %",
        "Other, custom, label",
    ]
    values = ["1,234", "Amount, USD", "BTC", "", "2.50", "3%", 'Text, "quoted"\nline']
    path = tmp_path / "assets.csv"
    _write_tab(path, [header, values])
    assert header[0] == "Amount, RUB"
    with path.open(newline="") as stream:
        assert stream.readline().rstrip("\r\n").split(",") == [
            "Amount RUB",
            "Amount USD",
            "Amount Currency",
            "Executed Rate RUB",
            "Close Rate USD",
            "APY %",
            "Other custom label",
        ]
        assert list(csv.reader(stream)) == [values]


def test_annual_rollover() -> None:
    """Keep the previous year separate even before the first new movement."""
    header = ["DateTime"]
    december = ["2031-12-31 23:59:59"]
    january = ["2032-01-01 00:00:00"]
    current = "current_year_transactions.csv"
    previous = "previous_year_transactions.csv"
    assert _annual_tabs([header, december], 2031) == {current: [header, december]}
    tabs = _annual_tabs([header, december], 2032)
    assert tabs == {current: [header], previous: [header, december]}
    assert _annual_tabs([header, january, december], 2032)[current] == [header, january]
    with pytest.raises(ValueError):
        _annual_tabs([header, ["invalid"]], 2032)


def test_obsidian_mirrors_tabs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Preserve edits, empty cells, old dates and manual entries on each run."""
    monkeypatch.setenv("FINANCE_OBSIDIAN_DIR", str(tmp_path))
    monkeypatch.setenv("FINANCE_REPORT_START_DATE", "2026-01-01")
    monkeypatch.setenv("FINANCE_ASSETS_GOOGLE_SHEET_NAME", "My Assets")
    monkeypatch.setenv("FINANCE_HISTORY_GOOGLE_SHEET_NAME", "Spendings")
    monkeypatch.setenv("GOOGLE_SA_JSON_PATH", "fake.json")
    monkeypatch.setenv("FINANCE_GOOGLE_SPREADSHEET_ID", "fake")
    db = tmp_path / "test.duckdb"
    monkeypatch.setenv("DUCKDB_PATH", str(db))
    with duckdb.connect(str(db)) as con:
        con.execute("create schema prod_integration_mart")
        con.execute(
            "create view prod_integration_mart.view_pnl_events as select 'Crypto' as portfolio, "
            "'BTC' as instrument, 1 as seq, 'private' as event_id, date '2026-01-02' as transacted_at"
        )
    assets = [["Type", "Amount", "Source"], ["Cash", 12.35, "Manual"]]
    history = [
        ["DateTime", "Description, raw", "Comment"],
        [44927, "Older"],
        [46022, "Edited,\ntext", "manual"],
        [],
        [46023.5, "Automatic"],
    ]
    module = "orchestration.assets_export_obsidian"
    monkeypatch.setattr(f"{module}._report_year", lambda: 2026)
    with patch(f"{module}.Credentials"), patch(f"{module}.build") as build:
        service = build.return_value.__enter__.return_value
        read = service.spreadsheets.return_value.values.return_value.batchGet
        read.return_value.execute.return_value = {
            "valueRanges": [{"values": assets}, {"values": history}]
        }
        previous = tmp_path / "previous_year_transactions.csv"
        previous.write_text("archive")
        for _ in range(2):
            (tmp_path / "assets.csv").write_text("stale")
            export_obsidian(None)
            read.assert_called_with(
                spreadsheetId="fake",
                ranges=["'My Assets'", "'Spendings'"],
                valueRenderOption="UNFORMATTED_VALUE",
                dateTimeRenderOption="SERIAL_NUMBER",
            )
            with (tmp_path / "assets.csv").open(newline="") as stream:
                assert list(csv.reader(stream)) == [assets[0], ["Cash", "12.35", "Manual"]]
            with (tmp_path / "current_year_transactions.csv").open(newline="") as stream:
                assert list(csv.reader(stream)) == [
                    ["DateTime", "Description raw", "Comment"],
                    ["2026-01-01 12:00:00", "Automatic", ""],
                ]
    assert (tmp_path / "pnl_events.csv").read_text().splitlines() == [
        "portfolio,instrument,seq,transacted_at",
        "Crypto,BTC,1,2026-01-02",
    ]
    with previous.open(newline="") as stream:
        assert list(csv.reader(stream)) == [
            ["DateTime", "Description raw", "Comment"],
            ["2025-12-31 00:00:00", "Edited,\ntext", "manual"],
        ]
    assert {p.name for p in tmp_path.glob("*.csv")} == {
        "assets.csv",
        "current_year_transactions.csv",
        "previous_year_transactions.csv",
        "pnl_events.csv",
    }


def test_missing_tab_keeps_both_files(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Finish both reads and writes before publishing either file."""
    monkeypatch.setenv("FINANCE_OBSIDIAN_DIR", str(tmp_path))
    for name in ("current_year_transactions.csv", "assets.csv"):
        (tmp_path / name).write_text("previous")
    with (
        patch("orchestration.assets_export_obsidian._read_tabs", return_value=[[["Type"]], []]),
        pytest.raises(ValueError, match="header"),
    ):
        export_obsidian(None)
    assert [p.read_text() for p in tmp_path.iterdir()] == ["previous", "previous"]


def test_obsidian_dependencies() -> None:
    """The standalone job reads the existing reports. Both pipelines wait for the writers."""
    assert defs.get_job_def("export_obsidian").graph.node_names() == ["export_obsidian"]
    for job in ("export_pipeline", "monthly_full_pipeline"):
        graph = defs.get_job_def(job).graph
        order = [node.name for node in graph.nodes_in_topological_order]
        for upstream in ("export_assets_to_google_sheets", "export_to_google_sheets"):
            assert order.index(upstream) < order.index("export_obsidian")
        if job == "monthly_full_pipeline":
            assert order.index("export_obsidian") < order.index("pipeline_maintenance")
