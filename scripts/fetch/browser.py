"""Use a temporary tab in running Chrome or a dedicated headless profile."""

from __future__ import annotations

import contextlib
import os
import re
import shutil
import subprocess
import sys
import time
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from urllib.request import urlopen

from playwright.sync_api import Error as PlaywrightError
from playwright.sync_api import Page, sync_playwright

from scripts.fetch.core import (
    CHROME_ARGS,
    CHROME_CHANNEL,
    DEFAULT_CDP_URL,
    PAGE_TIMEOUT_MS,
    ensure_dir,
    logger,
)


@dataclass
class RunConfig:
    """Browser launch settings for one fetch run."""

    headless: bool
    profile_dir: Path
    cdp: str | None
    cdp_auto: bool = False


def _available() -> bool:
    try:
        with urlopen(f"{DEFAULT_CDP_URL}/json/version", timeout=1) as response:
            return b"webSocketDebuggerUrl" in response.read()
    except OSError:
        return False


def _auto_endpoint(config: RunConfig) -> str | None:
    if _available():
        return DEFAULT_CDP_URL
    if config.headless:
        return None
    candidates = [
        os.getenv("DATA_BROWSER_CHROME_PATH"),
        shutil.which("google-chrome"),
        shutil.which("google-chrome-stable"),
        shutil.which("chrome"),
        "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    ]
    for key in ("PROGRAMFILES", "PROGRAMFILES(X86)", "LOCALAPPDATA"):
        if key in os.environ:
            candidates.append(str(Path(os.environ[key]) / "Google/Chrome/Application/chrome.exe"))
    chrome = next((p for p in candidates if p and Path(p).is_file()), None)
    if not chrome:
        raise RuntimeError("Set DATA_BROWSER_CHROME_PATH to your Chrome executable.")
    ensure_dir(config.profile_dir)
    logger.info("Starting marketplace Chrome with profile {}", config.profile_dir)
    subprocess.Popen(
        [
            chrome,
            f"--user-data-dir={config.profile_dir.resolve()}",
            f"--remote-debugging-port={DEFAULT_CDP_URL.rsplit(':', 1)[1]}",
            "--no-startup-window",
            "--window-size=1280,720",
            *CHROME_ARGS,
        ],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    for _ in range(30):
        time.sleep(0.5)
        if _available():
            return DEFAULT_CDP_URL
    raise TimeoutError(f"Check whether Chrome is already using {config.profile_dir}")


def _chrome_endpoint(url: str) -> str:
    """Chrome's inspect UI publishes a WebSocket path in DevToolsActivePort."""
    if url.rstrip("/") != "http://127.0.0.1:9222":
        return url
    if sys.platform == "win32":
        root = Path(os.environ["LOCALAPPDATA"]) / "Google/Chrome/User Data"
    elif sys.platform == "darwin":
        root = Path.home() / "Library/Application Support/Google/Chrome"
    else:
        root = Path(os.getenv("XDG_CONFIG_HOME") or Path.home() / ".config") / "google-chrome"
    try:
        port, path = (root / "DevToolsActivePort").read_text(encoding="utf-8").splitlines()
    except (OSError, ValueError):
        return url
    if port == "9222" and re.fullmatch(r"/devtools/browser/[a-zA-Z0-9-]+", path):
        return f"ws://127.0.0.1:{port}{path}"
    return url


@contextlib.contextmanager
def browser_page(config: RunConfig) -> Iterator[Page]:
    """Close only the fetcher's tab when sharing an existing Chrome session."""
    endpoint = _auto_endpoint(config) if config.cdp_auto else config.cdp
    with sync_playwright() as playwright, contextlib.ExitStack() as cleanup:
        if endpoint:
            logger.info("Connecting to Chrome.")
            try:
                browser = playwright.chromium.connect_over_cdp(
                    _chrome_endpoint(endpoint), no_defaults=True, timeout=60_000
                )
            except PlaywrightError:
                raise RuntimeError("Cannot connect to Chrome. Check the CDP endpoint.") from None
            page = browser.contexts[0].new_page()
            cleanup.callback(page.close)
        else:
            ensure_dir(config.profile_dir)
            context = playwright.chromium.launch_persistent_context(
                user_data_dir=str(config.profile_dir),
                channel=CHROME_CHANNEL,
                headless=config.headless,
                accept_downloads=True,
                args=list(CHROME_ARGS),
            )
            cleanup.callback(context.close)
            page = context.pages[0] if context.pages else context.new_page()
        page.set_default_timeout(PAGE_TIMEOUT_MS)
        yield page
