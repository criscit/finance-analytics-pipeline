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
from datetime import datetime, timedelta
from pathlib import Path

import duckdb

from scripts.fetch.browser import RunConfig, browser_page
from scripts.fetch.core import (
    DEFAULT_CDP_URL,
    DEFAULT_PROFILE_DIR,
    PROJECT_ROOT,
    FetchCtx,
    ensure_dir,
    ensure_logged_in,
    logger,
    resolve_finance_root,
)
from scripts.fetch.sources import build_sources
from scripts.fetch.sources.ozon import try_login_pin
from src.datacontract_io.contracts import DataContract
from src.duckdb_utils import report_start_date, table_exists
from src.utils import qident

REFRESH_OVERLAP = timedelta(days=7)


def _snapshot_window(
    key: str, database: Path, *, incremental: bool
) -> tuple[datetime, list[dict[str, str]]]:
    """Keep older raw rows and reread the entire overlap, including its first midnight."""
    start = datetime.combine(report_start_date(), datetime.min.time())
    table = f"{key}_transactions"
    if not database.is_file():
        return start, []
    with duckdb.connect(str(database), read_only=True) as con:
        if not table_exists(con, "prod_raw", table):
            return start, []
        target = f"prod_raw.{qident(table)}"
        if incremental:
            latest = con.execute(f"select max(transaction_dttm::date) from {target}").fetchone()[0]
            if latest and latest <= datetime.now().date():
                start = max(start, datetime.combine(latest - REFRESH_OVERLAP, datetime.min.time()))
        contract = DataContract.from_yaml(str(PROJECT_ROOT / "data/contracts" / f"{table}.yaml"))
        columns = contract.expected_columns()
        fields = ", ".join(qident(column) for column in columns)
        older = con.execute(
            f"select {fields} from {target} where transaction_dttm::timestamp < ? "
            "order by transaction_dttm desc, rowid",
            [start],
        ).fetchall()
    return start, [dict(zip(columns, row, strict=True)) for row in older]


def run(
    selected: list[str],
    config: RunConfig,
    *,
    saved: dict[str, Path] | None = None,
    incremental: bool = False,
) -> int:
    """Fetch each selected source in turn; return the number of failures."""
    if config.headless and "wb" in selected:
        logger.error("WB requires visible Chrome. Remove --headless or select --sources ozon.")
        return 2
    sources = build_sources()
    finance_root = resolve_finance_root()
    database = Path(os.getenv("DUCKDB_PATH", "data/warehouse/analytics.duckdb"))
    # The desktop collector sees the host side of the Compose warehouse mount.
    if database.is_relative_to("/app/data/warehouse"):
        database = database.relative_to("/app")
    database = PROJECT_ROOT / database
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
            try:
                cutoff, history = _snapshot_window(key, database, incremental=incremental)
                logger.info("[{}] Refresh from {}. Retaining {} rows.", key, cutoff, len(history))
                # WB handles delayed login redirects and wallet confirmation after navigation.
                if key != "wb":
                    step = try_login_pin if key == "ozon" and use_pin else None
                    use_pin = False
                    ensure_logged_in(page, source, step)
                result = source.fetch(FetchCtx(page, source, cutoff, out_dir, history))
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
