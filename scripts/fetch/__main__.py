"""CLI entry point for the transaction fetchers.

Starts or reuses marketplace Chrome. If needed, log in in the new tab.
Save Ozon and WB CSVs under FINANCE_DIR_HOST/Scraped/Marketplace/.

Usage::

    poetry run python -m scripts.fetch                 # all sources, headed
    poetry run python -m scripts.fetch --sources ozon  # one source
    poetry run python -m scripts.fetch --sources ozon --headless
"""

from __future__ import annotations

import argparse
import contextlib
import os
import sys
from collections.abc import Sequence
from pathlib import Path

from scripts.fetch.browser import RunConfig, browser_page
from scripts.fetch.core import (
    DEFAULT_CDP_URL,
    DEFAULT_PROFILE_DIR,
    FetchCtx,
    ensure_dir,
    ensure_logged_in,
    logger,
    resolve_finance_root,
)
from scripts.fetch.sources import build_sources
from scripts.fetch.sources.ozon import try_login_pin


def run(selected: list[str], config: RunConfig, *, saved: dict[str, Path] | None = None) -> int:
    """Fetch each selected source in turn; return the number of failures."""
    if config.headless and "wb" in selected:
        logger.error("WB requires visible Chrome. Remove --headless or select --sources ozon.")
        return 2
    sources = build_sources()
    finance_root = resolve_finance_root()
    # Dagster validates both completed snapshots before staging them for ingestion.
    output_root = finance_root / "Scraped"
    logger.info("Scrape output root: {}", output_root)

    failures = 0
    use_pin = (
        os.getenv("OZON_PIN_BACKEND") == "keyring"
        and config.cdp_auto
        and config.cdp == DEFAULT_CDP_URL
        and config.profile_dir.resolve() == DEFAULT_PROFILE_DIR.resolve()
        and not os.getenv("DEBUG")
        and not os.getenv("PWDEBUG")
    )
    with browser_page(config) as page:
        for key in selected:
            source = sources[key]
            out_dir = output_root.joinpath(*source.out_subdir)
            ensure_dir(out_dir)
            logger.info("=== {} (full snapshot) ===", source.name)
            try:
                # WB handles delayed login redirects and wallet confirmation after navigation.
                if key != "wb":
                    step = try_login_pin if key == "ozon" and use_pin else None
                    use_pin = False
                    ensure_logged_in(page, source, step)
                result = source.fetch(FetchCtx(page, source, None, out_dir))
            except Exception:  # keep going with the other sources
                failures += 1
                logger.exception("[{}] ERROR", source.name)
                continue
            if result is None:
                failures += 1
                logger.warning("[{}] No file produced.", source.name)
            else:
                if saved is not None:
                    saved[key] = result
                logger.success("[{}] Saved -> {}", source.name, result)
    return failures


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    known = ",".join(build_sources())
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--sources",
        default="all",
        help=f"Comma-separated subset of: {known} (default: all)",
    )
    parser.add_argument(
        "--headless",
        action="store_true",
        help="Ozon only. Reuse marketplace Chrome if open, otherwise run headlessly.",
    )
    parser.add_argument(
        "--profile-dir",
        default=str(DEFAULT_PROFILE_DIR),
        help=f"Persistent Chrome profile (default: {DEFAULT_PROFILE_DIR}).",
    )
    parser.add_argument(
        "--cdp",
        default=os.environ.get("FETCH_CDP_URL", ""),
        help=f"Running Chrome CDP endpoint (default: {DEFAULT_CDP_URL}).",
    )
    parser.add_argument(
        "--cdp-auto",
        action="store_true",
        help=argparse.SUPPRESS,
    )
    return parser.parse_args(argv)


def _force_utf8_stdio() -> None:
    """Emit UTF-8 so Cyrillic output/filenames don't crash on a cp1252 Windows console."""
    for stream in (sys.stdout, sys.stderr):
        with contextlib.suppress(AttributeError):
            stream.reconfigure(encoding="utf-8")  # type: ignore[union-attr]


def main(argv: Sequence[str] | None = None) -> int:
    _force_utf8_stdio()
    args = parse_args(argv)
    known = list(build_sources().keys())
    selected = known if args.sources == "all" else [s.strip() for s in args.sources.split(",")]
    unknown = [s for s in selected if s not in known]
    if unknown:
        logger.error("Unknown source(s): {}. Known: {}", unknown, known)
        return 2
    cdp = args.cdp or DEFAULT_CDP_URL
    return run(
        selected,
        RunConfig(
            headless=args.headless,
            profile_dir=Path(args.profile_dir),
            cdp=cdp,
            cdp_auto=not args.cdp or (args.cdp_auto and cdp == DEFAULT_CDP_URL),
        ),
    )


if __name__ == "__main__":
    raise SystemExit(main())
