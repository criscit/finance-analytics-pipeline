"""Export itemized receipts from the signed-in FNS desktop session."""

import csv
import json
import re
import time
from collections import Counter
from decimal import Decimal
from pathlib import Path
from typing import Any

from playwright.sync_api import Page, Route

from scripts.fetch.browser import RunConfig, browser_page
from scripts.fetch.core import DEFAULT_CDP_URL, DEFAULT_PROFILE_DIR, resolve_finance_root
from src.logging_config import logger

HOME = "https://mco.nalog.ru/"
LIST = HOME + "api/v1/receipt"
START = "2026-01-01"
CONFIG = Path(__file__).resolve().parents[2] / "data/fns_sellers.csv"


def sellers(path: Path) -> dict[str, str]:
    """Read an explicit, nonempty seller allowlist."""
    result = {}
    with path.open(encoding="utf-8-sig") as file:
        for row in csv.DictReader(file):
            inn = row["inn"].strip()
            name = row["seller"].strip()
            if not re.fullmatch(r"[0-9]{10}([0-9]{2})?", inn) or not name or inn in result:
                raise ValueError("Invalid or duplicate FNS seller")
            result[inn] = name
    if not result:
        raise ValueError("No FNS sellers configured")
    return result


def select_receipts(rows: list[dict[str, Any]], allowed: dict[str, str]) -> list[dict[str, Any]]:
    """Filter before requesting any fiscal details."""
    return [
        row for row in rows if row["createdDate"][:10] >= START and row["kktOwnerInn"] in allowed
    ]


def items(row: dict[str, Any], doc: dict[str, Any], seller: str) -> list[dict[str, Any]]:
    """Keep settlement stages separate and omit buyer and operator information."""
    if (
        doc["userInn"].strip() != row["kktOwnerInn"]
        or doc["dateTime"][:10] < START
        or Decimal(str(doc["totalSum"])) != Decimal(row["totalSum"])
        or not doc["items"]
    ):
        raise ValueError("Receipt details do not match FNS list")
    return [
        {
            "seller": seller,
            "inn": row["kktOwnerInn"],
            "fiscal_drive": row["fiscalDriveNumber"],
            "document": row["fiscalDocumentNumber"],
            "receipt_time": doc["dateTime"],
            "operation": doc["operationType"],
            "receipt_total": doc["totalSum"],
            "prepaid": doc.get("prepaidSum"),
            "payment_type": item.get("paymentType"),
            "line": n,
            "product": item.get("name"),
            "quantity": item.get("quantity"),
            "unit": item.get("itemsQuantityMeasure"),
            "price": item.get("price"),
            "amount": item["sum"],
        }
        for n, item in enumerate(doc["items"], 1)
    ]


def collect(page: Page, allowed: dict[str, str], target: Path) -> None:
    """Use the browser's own list request and publish only a complete snapshot."""

    def period(route: Route) -> None:
        payload = dict(route.request.post_data_json, dateFrom=START, limit=100, offset=0)
        route.continue_(post_data=json.dumps(payload))

    page.route(LIST, period)
    with page.expect_response(LIST, timeout=300_000) as event:
        page.goto(HOME, wait_until="domcontentloaded")
    response = event.value
    page.unroute(LIST)
    headers = {
        k: v
        for k, v in response.request.all_headers().items()
        if k in ("authorization", "content-type", "x-csrf-token")
    }

    def post(url: str, payload: dict[str, Any]) -> dict[str, Any]:
        time.sleep(0.25)
        result = page.request.post(url, headers=headers, data=payload, max_redirects=0)
        try:
            if not result.ok:
                raise RuntimeError(f"FNS returned HTTP {result.status}")
            return result.json()
        finally:
            result.dispose()

    batch = response.json()
    total = batch["totalCount"]
    unique = {}
    offset = 0
    while True:
        rows = batch["receipts"]
        offset += len(rows)
        if not rows or offset > total or batch["totalCount"] != total:
            raise RuntimeError("Empty or inconsistent FNS page")
        for row in select_receipts(rows, allowed):
            unique[row["fiscalDriveNumber"], row["fiscalDocumentNumber"]] = row
        if not batch["hasMore"]:
            break
        batch = post(
            LIST, dict(response.request.post_data_json, dateFrom=START, offset=offset, limit=100)
        )
    if offset != total or not unique:
        raise RuntimeError("Incomplete list or no matching receipts")
    selected = unique.values()
    logger.info("Selected receipts: {}", Counter(allowed[r["kktOwnerInn"]] for r in selected))
    output = []
    for n, row in enumerate(selected, 1):
        doc = post(LIST + "/fiscal_data", {"key": row["key"]})
        output.extend(items(row, doc, allowed[row["kktOwnerInn"]]))
        if n % 50 == 0:
            logger.info("{}/{}", n, len(selected))
    _publish(target, output)


def _publish(target: Path, output: list[dict[str, Any]]) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_suffix(".tmp")
    try:
        with temporary.open("x", encoding="utf-8", newline="") as file:
            writer = csv.DictWriter(file, fieldnames=list(output[0]))
            writer.writeheader()
            writer.writerows(output)
        temporary.replace(target)
    finally:
        temporary.unlink(missing_ok=True)
    logger.info("Saved {} items to {}", len(output), target.name)


if __name__ == "__main__":
    with browser_page(RunConfig(False, DEFAULT_PROFILE_DIR, DEFAULT_CDP_URL, cdp_auto=True)) as tab:
        collect(tab, sellers(CONFIG), resolve_finance_root() / "Scraped/FNS/items.csv")
