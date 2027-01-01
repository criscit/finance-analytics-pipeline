"""Read T-Invest accounts, portfolios and executed operations into DuckDB."""

import hashlib
import json
import os
import ssl
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, HTTPSHandler, Request, build_opener

import duckdb

from src.datacontract_io.contracts import DataContract
from src.datacontract_io.paths import resolve_contract_path
from src.duckdb_utils import ensure_meta_schema

MAX_RETRIES = 3
RATE_LIMIT = 429
BASE = "https://invest-public-api.tbank.ru/rest/tinkoff.public.invest.api.contract.v1."
Record = dict[str, Any]


class NoRedirect(HTTPRedirectHandler):
    """Keep the authorization header on the configured host."""

    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        """Reject redirects."""
        return


def request(method: str, **body: Any) -> Record:
    """Retry transient errors without logging headers or response bodies."""
    context = ssl.create_default_context(cafile=str(Path(__file__).with_suffix(".crt")))
    client = build_opener(NoRedirect(), HTTPSHandler(context=context))
    req = Request(
        BASE + method,
        data=json.dumps(body).encode(),
        headers={
            "Authorization": "Bearer " + os.environ["T_INVEST_TOKEN"].strip(),
            "Content-Type": "application/json",
        },
    )
    for attempt in range(MAX_RETRIES + 1):
        delay = 2**attempt
        try:
            with client.open(req, timeout=30) as response:
                return dict(json.load(response))
        except HTTPError as exc:
            if exc.code not in (RATE_LIMIT, 500, 502, 503, 504) or attempt == MAX_RETRIES:
                raise RuntimeError(f"T-Invest {method}: HTTP {exc.code}") from None
            if exc.code == RATE_LIMIT:
                delay = 60
        except (URLError, TimeoutError):
            if attempt == MAX_RETRIES:
                raise RuntimeError(f"T-Invest {method}: connection failed") from None
        time.sleep(delay)
    raise RuntimeError("T-Invest retries exhausted")


def history(account: Record, until: str) -> list[Record]:
    """Read all pages from account opening with a fixed UTC cutoff."""
    params = {
        "accountId": account["id"],
        "from": account["openedDate"],
        "to": until,
        "limit": 1000,
        "state": "OPERATION_STATE_EXECUTED",
    }
    seen: set[str] = set()
    items: dict[str, Record] = {}
    while True:
        page = request("OperationsService/GetOperationsByCursor", **params)
        for item in page["items"]:
            if (
                item["brokerAccountId"] != account["id"]
                or not item["id"]
                or item["state"] != params["state"]
                or not item["date"]
                or not item["type"]
            ):
                raise ValueError("Invalid T-Invest operation")
            if items.setdefault(item["id"], item) != item:
                raise ValueError("Conflicting T-Invest operation")
        if not page["hasNext"]:
            return list(items.values())
        cursor = page.get("nextCursor")
        if not cursor or cursor in seen:
            raise ValueError("Invalid T-Invest pagination")
        seen.add(cursor)
        params["cursor"] = cursor


def collect(until: str) -> list[Record]:
    """Finish all network calls before opening the warehouse for writing."""
    accounts = request("UsersService/GetAccounts", status="ACCOUNT_STATUS_ALL")["accounts"]
    if not accounts or len({a["id"] for a in accounts}) != len(accounts):
        raise ValueError("Empty or duplicate T-Invest account list")
    rows = []
    for account in accounts:
        key = account["id"]
        portfolio = balances = None
        if account["status"] == "ACCOUNT_STATUS_OPEN":
            portfolio = request("OperationsService/GetPortfolio", accountId=key, currency="RUB")
            balances = request("OperationsService/GetPositions", accountId=key)
            if (
                portfolio["accountId"] != key
                or balances["accountId"] != key
                or portfolio["totalAmountPortfolio"]["currency"].lower() != "rub"
                or balances["limitsLoadingInProgress"]
                or not isinstance(portfolio["positions"], list)
                or not isinstance(balances["money"], list)
            ):
                raise ValueError("Incomplete T-Invest portfolio")
        elif account["status"] != "ACCOUNT_STATUS_CLOSED":
            raise ValueError("Unexpected T-Invest account status")
        rows.append(
            {
                "snapshot_at": until,
                "account_id": key,
                "account": account,
                "portfolio": portfolio,
                "balances": balances,
                "operations": history(account, until),
            }
        )
    return rows


def load(db_path: str) -> dict[str, int]:
    """Atomically refresh the UTC day and register the dbt selector."""
    contract = DataContract.from_yaml(resolve_contract_path("t_invest"))
    now = datetime.now(UTC)
    rows = collect(now.isoformat().replace("+00:00", "Z"))
    values = []
    for row in rows:
        if list(row) != contract.expected_columns() or any(
            row[c.name] is None and not c.nullable for c in contract.columns
        ):
            raise ValueError("Invalid T-Invest snapshot")
        values.append([json.dumps(v) if isinstance(v, dict | list) else v for v in row.values()])
    payload = json.dumps(rows).encode()
    digest = hashlib.md5(payload, usedforsecurity=False).hexdigest()
    with duckdb.connect(db_path) as con:
        con.execute("begin")
        ensure_meta_schema(con)
        con.execute(
            """create table if not exists prod_raw.t_invest (
            snapshot_at varchar, account_id varchar, account varchar, portfolio varchar,
            balances varchar, operations varchar, __load_key varchar, processed_at timestamp)"""
        )
        con.execute(
            "delete from prod_raw.t_invest where snapshot_at[:10] = ?", [now.date().isoformat()]
        )
        con.executemany(
            "insert into prod_raw.t_invest values (?,?,?,?,?,?,?,now())",
            [[*v, digest] for v in values],
        )
        con.execute(
            """insert into prod_meta.ingest_ledger
            (source_system_nm, table_nm, file_path, file_size, md5, processed_at, archived_at)
            values ('T-Invest','t_invest',?,?,?,now(),now())""",
            [f"api://t_invest/{now.isoformat()}", len(payload), digest],
        )
        con.execute("commit")
    return {"accounts": len(rows), "operations": sum(len(r["operations"]) for r in rows)}


if __name__ == "__main__":
    print(load(os.environ["DUCKDB_PATH"]))  # noqa: T201
