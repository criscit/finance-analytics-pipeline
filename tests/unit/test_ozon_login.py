"""Verify Ozon Bank keyboard entry without a browser or saved credentials."""

from unittest.mock import MagicMock, call, patch

import pytest

from scripts.fetch.core import LOGIN_POLL_SECONDS, ensure_logged_in
from scripts.fetch.sources import ozon


def test_login_poll_processes_redirect_events() -> None:
    """A redirect back from sign-in must reach Playwright before the next URL check."""
    page = MagicMock(url="https://finance.ozon.ru/signin")
    page.locator.return_value.count.return_value = 1
    page.locator.return_value.nth.return_value.is_visible.return_value = False
    page.wait_for_timeout.side_effect = lambda _: setattr(page, "url", ozon.URL_OZON)
    with (
        patch("scripts.fetch.core.goto"),
        patch("time.sleep", side_effect=AssertionError("Blocking sleep stalls browser events")),
    ):
        ensure_logged_in(page, ozon.SOURCE)
    page.wait_for_timeout.assert_called_once_with(LOGIN_POLL_SECONDS * 1000)


@pytest.mark.parametrize("advance", [True, False])
def test_pin_waits_for_each_active_cell(advance: bool) -> None:
    """A stalled indicator must stop input before another digit is sent."""
    page = MagicMock(url=ozon.URL_OZON)
    form = page.locator.return_value
    form.count.return_value = 1
    field, cells = MagicMock(), MagicMock()
    form.locator.side_effect = [field, cells]
    field.count.return_value = 1
    field.input_value.return_value = ""
    target = field.element_handle.return_value
    target.input_value.return_value = ""
    cells.count.return_value = ozon.PIN_LENGTH
    cells.nth.side_effect = lambda index: MagicMock(
        evaluate=MagicMock(return_value=advance or index == 0)
    )
    with patch.object(ozon, "_read_login_pin", return_value="0123") as lookup:
        assert ozon.try_login_pin(page)
        lookup.assert_called_once_with()
    digits = "0123" if advance else "0"
    assert target.press.call_args_list == [
        call(f"Digit{digit}", delay=80, timeout=1500) for digit in digits
    ]


def test_pin_ignores_other_origins_and_prompts() -> None:
    """Only the sign-in prompt may trigger keyring access."""
    page = MagicMock(url="https://finance.ozon.ru.example.org/")
    with patch.object(ozon, "_read_login_pin") as lookup:
        assert not ozon.try_login_pin(page)
        page.locator.assert_not_called()
        page.url = ozon.URL_OZON
        form = page.locator.return_value
        form.count.return_value = 1
        form.get_by_text.return_value.first.is_visible.return_value = False
        assert not ozon.try_login_pin(page)
        lookup.assert_not_called()
