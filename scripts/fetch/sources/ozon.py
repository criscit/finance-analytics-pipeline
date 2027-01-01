"""Ozon Bank: scrape operations and enrich purchases with order item names."""

from __future__ import annotations

import contextlib
import re
import subprocess
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlsplit

from playwright.sync_api import Locator, Page
from playwright.sync_api import TimeoutError as PlaywrightTimeoutError

from scripts.fetch.core import (
    ACTION_TIMEOUT_MS,
    FetchCtx,
    SourceConfig,
    allocate_cash_flow,
    dump_discovery,
    logger,
    parse_amount,
    settle,
    stamp,
    write_csv,
)

URL_OZON = "https://finance.ozon.ru/lk/operations"
PIN_LENGTH = 4


def _read_login_pin() -> str:
    result = subprocess.run(
        [
            "/usr/bin/keyring",
            "-b",
            "keyring.backends.SecretService.Keyring",
            "get",
            "finance-analytics-pipeline",
            "ozon-bank-login",
        ],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
        timeout=10,
        check=True,
    )
    return result.stdout.strip()


def try_login_pin(page: Page) -> bool:
    """Consume one attempt only on the top-level Ozon Bank sign-in prompt."""
    if not page.url.startswith("https://finance.ozon.ru/"):
        return False
    form = page.locator('[data-testid="pincode-form-desktop"]:visible')
    prompt = form.get_by_text("Введите код-пароль для входа", exact=True)
    if form.count() != 1 or not prompt.first.is_visible():
        return False
    field = form.locator('input[data-testid="pincode-input"][inputmode="numeric"]')
    cells = form.locator('[data-testid="cell"]')
    if field.count() != 1 or field.input_value() or cells.count() != PIN_LENGTH:
        return True
    try:
        pin = _read_login_pin()
        if not re.fullmatch(r"[0-9]{4}", pin):
            raise ValueError("Invalid keyring entry")
        # The hidden input can contain four digits while all visible cells are empty.
        # Press keys on the original element and verify each advance before continuing.
        page.bring_to_front()
        target = field.element_handle(timeout=2000)
        if target is None or target.input_value():
            raise RuntimeError("PIN field changed")
        target.focus()
        for index, digit in enumerate(pin):
            for _ in range(15):
                if cells.nth(index).evaluate("e => e.classList.contains('active')", timeout=500):
                    break
                page.wait_for_timeout(100)
            else:
                logger.warning("[ozon] PIN indicator did not advance. Stopping automatic input.")
                return True
            if not prompt.first.is_visible() or not target.evaluate(
                """e => location.origin === 'https://finance.ozon.ru' && window === top
                    && e.isConnected && document.activeElement === e
                    && !e.disabled && !e.readOnly"""
            ):
                return True
            target.press(f"Digit{digit}", delay=80, timeout=1500)
            page.wait_for_timeout(150)
    except Exception:
        # Playwright exceptions can include arguments. Keep them out of Loguru diagnostics.
        logger.warning("[ozon] Automatic login unavailable. Complete login manually.")
    return True


OPERATION_LIST = "[role=dialog] .virtual-list-wrapper"
ALL_OPERATIONS = "[data-testid='history-all-operations-button']"
OPERATION_ROW = f'{OPERATION_LIST} [data-testid="operation-cell"]'
ORDER_LINK_TEXT = "Посмотреть заказ"
MAX_SCROLL_STEPS = 250
SCROLL_IDLE_LIMIT = 5
DETAIL_OPERATION_TYPE_INDEX = 1
DETAIL_LOAD_ATTEMPTS = 12
ITEM_STATUS_VALUES = {
    "Отменен",
    "Отменён",
    "Получен",
}


def _operation_list(page: Page) -> Locator:
    return page.locator(OPERATION_LIST).first


def _open_operations_list(page: Page, out_dir: Path) -> bool:
    if page.locator('[data-testid="notice-modal"]:visible').count():
        page.keyboard.press("Escape")
        page.wait_for_timeout(650)
    if _operation_list(page).count() > 0:
        return True

    page.goto(URL_OZON, wait_until="domcontentloaded", timeout=ACTION_TIMEOUT_MS * 2)
    page.wait_for_timeout(5_000)
    if _operation_list(page).count() > 0:
        return True

    button = page.locator(ALL_OPERATIONS).first
    if button.count() > 0:
        button.evaluate("(e) => e.click()")
        page.wait_for_selector(OPERATION_LIST, timeout=ACTION_TIMEOUT_MS)
        return True

    dump_discovery(page, out_dir, "ozon_operations_list_not_open")
    logger.warning(
        "[ozon] Operations list is not open and the all-operations button was not found."
    )
    return False


def _operation_datetime(text: str) -> datetime | None:
    match = re.search(r"(\d{2})\.(\d{2})\.(\d{4}),\s*(\d{2}):(\d{2})", text)
    if not match:
        return None
    day, month, year, hour, minute = match.groups()
    with contextlib.suppress(ValueError):
        return datetime(int(year), int(month), int(day), int(hour), int(minute))
    return None


def _detail_lines(page: Page) -> list[str]:
    text = page.locator("[role=dialog]").last.inner_text(timeout=ACTION_TIMEOUT_MS)
    return [line.strip() for line in text.splitlines() if line.strip()]


def _wait_for_detail_lines(page: Page) -> list[str]:
    for _ in range(DETAIL_LOAD_ATTEMPTS):
        lines = _detail_lines(page)
        text = "\n".join(lines)
        if _operation_datetime(text) and _amount_from_lines(lines):
            return lines
        page.wait_for_timeout(500)
    return _detail_lines(page)


def _amount_from_lines(lines: list[str]) -> str:
    for line in lines:
        if "₽" in line and re.search(r"[+\-−]", line):
            return parse_amount(line)
    return ""


def _order_url(page: Page) -> str:
    link = page.locator("a", has_text=ORDER_LINK_TEXT).last
    if link.count() == 0:
        return ""
    with contextlib.suppress(Exception):
        return link.get_attribute("href") or ""
    return ""


def _item_status(lines: list[str], price_index: int, block_end_index: int) -> str:
    for candidate in lines[price_index + 1 : block_end_index]:
        if candidate in ITEM_STATUS_VALUES:
            return candidate
    for candidate in reversed(lines[max(0, price_index - 16) : price_index]):
        if candidate in ITEM_STATUS_VALUES:
            return candidate
    return ""


def _extract_order_items(lines: list[str]) -> list[dict[str, str]]:
    items: list[dict[str, str]] = []
    ignored = {
        "В корзину",
        "Оценить товар",
        "Оценить заказ",
        "Оставить чаевые",
        "Связаться с продавцом",
    }
    attribute_re = re.compile(r"^[А-ЯA-ZЁа-яa-zё ]+:\s*")
    for index, line in enumerate(lines):
        if line != "В корзину":
            continue

        price_index = None
        for candidate_index in range(index - 1, max(-1, index - 8), -1):
            if "₽" in lines[candidate_index]:
                price_index = candidate_index
                break
        if price_index is None:
            continue

        fallback = ""
        for candidate in lines[price_index + 1 : index]:
            if candidate in ignored or candidate in ITEM_STATUS_VALUES or "₽" in candidate:
                continue
            if not fallback:
                fallback = candidate
            if attribute_re.match(candidate):
                continue
            if candidate and not any(item["item"] == candidate for item in items):
                items.append(
                    {
                        "order_item_num": str(len(items) + 1),
                        "item_status": _item_status(lines, price_index, index),
                        "item": candidate,
                        "item_amt_rub": parse_amount(lines[price_index]),
                    }
                )
                break
        if fallback and not any(item["item"] == fallback for item in items):
            items.append(
                {
                    "order_item_num": str(len(items) + 1),
                    "item_status": _item_status(lines, price_index, index),
                    "item": fallback,
                    "item_amt_rub": parse_amount(lines[price_index]),
                }
            )
    return items


def _shipment_items(page: Page) -> list[dict[str, str]]:
    """Read the product names next to price blocks, including unavailable products."""
    products = page.locator('[data-widget="shipmentWidget"]').evaluate_all(
        """shipments => shipments.flatMap(shipment => {
            const result = [];
            const seen = new Set();
            for (const price of shipment.querySelectorAll('span')) {
                if (price.childElementCount || !price.innerText.includes('₽')) continue;
                const block = price.parentElement.parentElement;
                const name = block.nextElementSibling?.querySelector('span')?.innerText.trim();
                if (!name || seen.has(block) || name.includes('₽')) continue;
                seen.add(block);
                result.push([price.innerText, name, shipment.innerText.split('\\n')[0]]);
            }
            return result;
        })"""
    )
    return [
        {
            "order_item_num": str(index),
            "item_status": status.strip(),
            "item": name,
            "item_amt_rub": parse_amount(price),
        }
        for index, (price, name, status) in enumerate(products, start=1)
    ]


def _click_order_and_read_items(page: Page) -> tuple[str, list[dict[str, str]]]:
    order_url = _order_url(page)
    if not order_url:
        return "", []

    try:
        logger.info("[ozon] clicking order page {}", order_url)
        with page.context.expect_page(timeout=ACTION_TIMEOUT_MS) as popup_info:
            page.locator("a", has_text=ORDER_LINK_TEXT).last.evaluate(
                "e => e.click()", timeout=ACTION_TIMEOUT_MS
            )
        order_page = popup_info.value
        order_page.wait_for_load_state("domcontentloaded", timeout=ACTION_TIMEOUT_MS * 2)
        settle(order_page)
        products = _shipment_items(order_page)
        if products:
            return order_url, products
        lines = [
            line.strip()
            for line in order_page.locator("body")
            .inner_text(timeout=ACTION_TIMEOUT_MS)
            .splitlines()
            if line.strip()
        ]
    except PlaywrightTimeoutError:
        logger.warning("[ozon] Order page did not open after clicking {}", order_url)
        return order_url, []
    except Exception:
        logger.exception("[ozon] Failed to read order page {}", order_url)
        return order_url, []
    finally:
        if "order_page" in locals():
            with contextlib.suppress(Exception):
                order_page.close()

    return order_url, _extract_order_items(lines)


def _operation_category(operation_text: str) -> str:
    lines = [line.strip() for line in operation_text.splitlines() if line.strip()]
    return lines[-1] if lines else ""


def _read_operation_detail(page: Page, category: str) -> list[dict[str, str]]:
    lines = _wait_for_detail_lines(page)
    detail_text = "\n".join(lines)
    status = lines[DETAIL_OPERATION_TYPE_INDEX] if len(lines) > DETAIL_OPERATION_TYPE_INDEX else ""
    operation_dt = _operation_datetime(detail_text)
    amount = _amount_from_lines(lines)
    operation_id = urlsplit(page.url).path.rstrip("/").rsplit("/", 1)[-1]
    if not operation_dt or not amount or not status or operation_id in ("", "operations"):
        raise RuntimeError("Incomplete Ozon operation. Aborting partial export.")

    order_items: list[dict[str, str]] = []
    order_url = ""
    if "возврат" in status.lower() or "возврат" in category.lower():
        # A partial refund has its own bank amount. Never replay the original basket.
        order_url = _order_url(page)
    elif "успешная покупка" in status.lower():
        order_url, order_items = _click_order_and_read_items(page)

    base_row = {
        "transaction_dttm": operation_dt.isoformat(sep=" "),
        "order_amt_rub": amount,
        "item_amt_rub": "",
        "status": status,
        "category": category,
        "order_item_num": "",
        "item_status": "",
        "item": "",
        "order_url": order_url,
        "raw_details": detail_text,
        "operation_id": operation_id,
    }
    return _operation_rows(base_row, order_items)


def _operation_rows(base: dict[str, str], items: list[dict[str, str]]) -> list[dict[str, str]]:
    """Keep the original bank amount and count it exactly once across all item rows."""
    status = base["status"].casefold()
    amount = Decimal(base["order_amt_rub"])
    if "не удалась" in status or "не удался" in status or "отклон" in status:
        amount = Decimal(0)
    elif "успешный возврат" in status and amount <= 0:
        raise ValueError("A successful Ozon refund must be a credit")

    return allocate_cash_flow(base, items, amount)


def _back_to_operations_list(page: Page) -> None:
    page.go_back(wait_until="domcontentloaded", timeout=ACTION_TIMEOUT_MS)
    page.wait_for_selector(OPERATION_LIST, timeout=ACTION_TIMEOUT_MS)


def _scroll_position(page: Page) -> tuple[float, float]:
    top, height = _operation_list(page).evaluate("(e) => [e.scrollTop, e.scrollHeight]")
    return float(top), float(height)


def _scroll_history(page: Page, top: float) -> None:
    """Force a frame so the virtual list renders even when Chrome is throttled."""
    _operation_list(page).evaluate("(e, top) => e.scrollTo({top, behavior: 'instant'})", top)
    page.wait_for_timeout(200)
    with contextlib.suppress(PlaywrightTimeoutError):
        page.screenshot(clip={"x": 0, "y": 0, "width": 1, "height": 1}, timeout=650)
    page.wait_for_timeout(400)


def _visible_entries(page: Page) -> list[tuple[int, str | None]]:
    """Read stable list indices and the associated operation text in one DOM snapshot."""
    cells = _operation_list(page).locator("[data-index]")
    entries = cells.evaluate_all(
        """els => els.map(el => [Number(el.dataset.index),
            el.querySelector('[data-testid="operation-cell"]')?.innerText ?? null])"""
    )
    if not entries:
        raise RuntimeError("Ozon history disappeared. Aborting partial export.")
    return sorted((index, text) for index, text in entries)


def _click_visible_operation(page: Page, index: int, expected: str) -> None:
    if not expected.strip():
        raise RuntimeError("Empty Ozon operation. Aborting partial export.")
    operation = _operation_list(page).locator(
        f'[data-index="{index}"] [data-testid="operation-cell"]'
    )
    clicked = operation.evaluate(
        """(e, text) => {
            if (e.innerText !== text) return false;
            e.click();
            return true;
        }""",
        expected,
        timeout=ACTION_TIMEOUT_MS,
    )
    if not clicked:
        raise RuntimeError("Ozon history changed during collection. Please retry.")
    page.wait_for_url(re.compile(r"/lk/operations/[^/?#]+"), timeout=ACTION_TIMEOUT_MS)


def _append_new_rows(
    rows: list[dict[str, str]],
    seen_rows: set[tuple[str, str]],
    detail_rows: list[dict[str, str]],
) -> None:
    for row in detail_rows:
        row_key = (row["operation_id"], row["order_item_num"])
        if row_key in seen_rows:
            continue
        seen_rows.add(row_key)
        rows.append(row)
        logger.info(
            "[ozon] collected {} {} {} #{}",
            row["transaction_dttm"],
            row["order_amt_rub"],
            row["status"],
            row["order_item_num"],
        )


def _collect_operations(ctx: FetchCtx) -> list[dict[str, str]]:
    page = ctx.page
    seen_rows: set[tuple[str, str]] = set()
    next_index = 0
    rows: list[dict[str, str]] = []
    idle_scrolls = 0
    page.bring_to_front()
    _scroll_history(page, 0)

    for _ in range(MAX_SCROLL_STEPS):
        top, height = _scroll_position(page)
        for index, operation_text in _visible_entries(page):
            if index < next_index:
                continue
            if index != next_index:
                raise RuntimeError(f"Skipped Ozon history entry {next_index}. Aborting export.")
            next_index += 1
            if operation_text is None:  # Date heading
                continue
            _click_visible_operation(page, index, operation_text)
            detail_rows = _read_operation_detail(page, _operation_category(operation_text))
            _back_to_operations_list(page)
            if _scroll_position(page)[0] != top:
                _scroll_history(page, top)
            if _reached_cutoff(detail_rows, ctx.cutoff):
                return rows
            _append_new_rows(rows, seen_rows, detail_rows)

        step = _operation_list(page).evaluate("e => Math.floor(e.clientHeight * 0.65)")
        _scroll_history(page, top + step)
        if _scroll_position(page) == (top, height):
            idle_scrolls += 1
        else:
            idle_scrolls = 0
        if idle_scrolls >= SCROLL_IDLE_LIMIT:
            if not _operation_list(page).evaluate(
                "e => e.scrollTop + e.clientHeight >= e.scrollHeight - 2"
            ):
                raise RuntimeError("Ozon history stopped scrolling before the end.")
            break
    else:
        raise RuntimeError("Reached Ozon scroll limit. Aborting partial export.")

    return rows


def _reached_cutoff(rows: list[dict[str, str]], cutoff: datetime | None) -> bool:
    if not rows or not cutoff or not rows[0]["transaction_dttm"]:
        return False
    return datetime.fromisoformat(rows[0]["transaction_dttm"]) < cutoff


def fetch(ctx: FetchCtx) -> Path | None:
    """Scrape Ozon Bank operation history and enrich purchases with order items."""
    if not _open_operations_list(ctx.page, ctx.out_dir):
        return None
    ctx.page.locator(OPERATION_ROW).first.wait_for(timeout=ACTION_TIMEOUT_MS)

    rows = _collect_operations(ctx)
    rows.extend(ctx.history)
    if not rows:
        logger.info("[ozon] No operations collected.")
        return None

    target = ctx.out_dir / f"ozon_{stamp()}.csv"
    write_csv(target, rows)
    return target


SOURCE = SourceConfig(
    name="ozon",
    platform_name="Ozon",
    url=URL_OZON,
    out_subdir=("Marketplace", "Ozon", "transactions"),
    # observed: logged-out stays on finance.ozon.ru/ and shows a sign-in or PIN form
    login_markers=("id.ozon.ru", "/signin"),
    # The public landing page can appear after an initial /lk/ navigation.
    ready_selector=f"{OPERATION_LIST}:visible, {ALL_OPERATIONS}:visible",
    auth_selector=(
        '[data-testid="obi-test-id-header-login"] button:has-text("Войти"), '
        '[data-testid="obi-test-id-borderless-button"]:has-text("Войти"), '
        '[data-testid="pincode-form-desktop"]'
    ),
    fetch=fetch,
)
