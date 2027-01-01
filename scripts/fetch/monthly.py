"""Handle one local systemd socket request in the desktop user's Chrome session."""

import json
import sys
from pathlib import Path

from scripts.fetch.__main__ import run
from scripts.fetch.browser import RunConfig
from scripts.fetch.core import DEFAULT_CDP_URL, DEFAULT_PROFILE_DIR, resolve_finance_root


def main() -> None:
    """Only allow a health check or a fixed pair of headed scrapers."""
    request = sys.stdin.buffer.readline(32)
    if request == b"ping\n":
        sys.stdout.write('{"ready":true}\n')
        return
    if request != b"scrape\n":
        raise SystemExit("Unknown scraper request")
    if not resolve_finance_root().is_dir():
        raise SystemExit("Finance directory unavailable")
    saved: dict[str, Path] = {}
    config = RunConfig(False, DEFAULT_PROFILE_DIR, DEFAULT_CDP_URL, cdp_auto=True)
    if run(["wb", "ozon"], config, saved=saved, incremental=True):
        raise SystemExit("Marketplace scrape failed")
    sys.stdout.write(json.dumps({key: path.name for key, path in saved.items()}) + "\n")


if __name__ == "__main__":
    main()
