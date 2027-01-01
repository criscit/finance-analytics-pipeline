"""Check pagination and snapshot replacement without credentials."""

from pathlib import Path
from unittest.mock import patch

import duckdb
import pytest

from src.ingestion.t_invest import history, load

ACCOUNT = {"id": "a", "openedDate": "2025-01-01T00:00:00Z", "status": "ACCOUNT_STATUS_CLOSED"}
ITEM = {
    "brokerAccountId": "a",
    "id": "1",
    "type": "OPERATION_TYPE_INPUT",
    "date": "2026-01-01T00:00:00Z",
    "state": "OPERATION_STATE_EXECUTED",
}
PAGE = {"hasNext": True, "nextCursor": "next", "items": [ITEM]}


def test_pagination() -> None:
    """Repeated boundary records should occur once."""
    last = {"hasNext": False, "items": [ITEM, {**ITEM, "id": "2"}]}
    with patch("src.ingestion.t_invest.request", side_effect=[PAGE, last]) as api:
        assert history(ACCOUNT, "end") == last["items"]
        assert api.call_args.kwargs["cursor"] == "next"
        assert api.call_args.kwargs["to"] == "end"


def test_repeated_cursor() -> None:
    """Fail on a looping page instead of accepting partial history."""
    with (
        patch("src.ingestion.t_invest.request", return_value=PAGE),
        pytest.raises(ValueError, match="pagination"),
    ):
        history(ACCOUNT, "end")


def test_refresh(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep the last complete snapshot when a later request fails."""
    monkeypatch.setenv("DATA_CONTRACTS_PATH", "data/contracts")
    db = str(tmp_path / "test.duckdb")
    replies = [{"accounts": [ACCOUNT]}, {"hasNext": False, "items": [ITEM]}]
    with patch("src.ingestion.t_invest.request", side_effect=replies * 2 + [{"accounts": []}]):
        load(db)
        load(db)
        with pytest.raises(ValueError, match="account list"):
            load(db)
    with duckdb.connect(db) as con:
        assert con.execute("select account_id from prod_raw.t_invest").fetchall() == [("a",)]
