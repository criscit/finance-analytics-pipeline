"""Annual local finance workbooks."""

import csv
import math
import os
from collections import defaultdict
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from zipfile import ZipFile

import duckdb
from openpyxl import Workbook, load_workbook
from openpyxl.styles import Font, PatternFill
from openpyxl.utils import get_column_letter
from openpyxl.worksheet.datavalidation import DataValidation

SPENDING = "DateTime,Platform Name,Expense Type,Category,SubCategory,Description,Amount RUB,Amount USD,Comment,movement_id".split(
    ","
)
ASSETS = "Type,Platform Name,Category,Description,Amount Currency,Currency,Amount RUB,Amount USD,APY %,Source,Comments".split(
    ","
)
MILLISECOND = 0.001
MANAGED = "finance-analytics-pipeline"
Row = tuple[Any, ...]


def _legacy(path: Path, header: list[str]) -> list[Row]:
    """Import the last local snapshot only when initializing the vault."""
    if not path.exists():
        return []
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream)
        if next(reader) != header:
            raise ValueError(f"Unexpected columns in {path}")
        return [
            tuple(
                (
                    (
                        datetime.fromisoformat(v)
                        if h == "DateTime"
                        else float(v) if h.startswith("Amount ") or h == "APY %" else v
                    )
                    if v
                    else None
                )
                for h, v in zip(header, row, strict=True)
            )
            for row in reader
            if any(row)
        ]


def _key(row: Row) -> Row:
    return (row[0].replace(microsecond=0), row[1], *(round(float(v or 0), 2) for v in row[6:8]))


def _merge(rows: list[Row], existing: list[Row], legacy: bool) -> list[Row]:
    pending = {r[-1]: r for r in rows}
    if len(pending) != len(rows) or not all(pending):
        raise ValueError("Missing or repeated movement_id")
    index: dict[Row, list[Row]] = defaultdict(list)
    if legacy:
        for r in rows:
            index[_key(r)].append(r)
    result = []
    for original in existing:
        row = original
        if legacy:
            candidates = index[_key(row)]
            match = next(
                (r for r in candidates if r[5] == row[5]), candidates[0] if candidates else None
            )
            if match:
                candidates.remove(match)
            row = (*row, match[-1] if match else None)
        if row[-1]:
            source = pending.pop(row[-1], None)
            if (
                not source
                or _key(row)[:2] != _key(source)[:2]
                or not all(_same(row[i], source[i]) for i in (6, 7))
            ):
                raise ValueError(f"Review corrected or duplicate Spendings movement {row[-1]}")
        result.append(row)
    for r in pending.values():
        result.append((*r[:2], *(None if x == "NONE" else x for x in r[2:5]), *r[5:]))
    return result


def _rows(book: Any, title: str, header: list[str]) -> list[Row]:
    if title not in book.sheetnames:
        return []
    values = book[title].values
    if tuple(header) != next(values, ())[: len(header)]:
        raise ValueError(f"Unexpected {title} columns")
    return [row[: len(header)] for row in values if any(v is not None for v in row[: len(header)])]


def _same(a: Any, b: Any) -> bool:
    if isinstance(a, int | float | Decimal) and isinstance(b, int | float | Decimal):
        return math.isclose(a, b, rel_tol=1e-14)
    if isinstance(a, datetime) and isinstance(b, datetime):
        return abs((a - b).total_seconds()) < MILLISECOND
    return a == b or (a in (None, "") and b in (None, ""))


def _write(book: Any, name: str, header: list[str], rows: list[Row]) -> bool:
    old = _rows(book, name, header)
    if (
        name in book.sheetnames
        and len(old) == len(rows)
        and all(
            _same(x, y) for a, b in zip(old, rows, strict=False) for x, y in zip(a, b, strict=False)
        )
    ):
        return False
    sheet = book[name] if name in book.sheetnames else book.create_sheet(name)
    sheet.freeze_panes = "A2"
    sheet.auto_filter.ref = f"A1:{get_column_letter(len(header))}{len(rows)+1}"
    for i, label in enumerate(header, 1):
        cell = sheet.cell(1, i, label)
        cell.font = Font(color="FFFFFF", bold=True)
        cell.fill = PatternFill("solid", fgColor="20546A")
        sheet.column_dimensions[cell.column_letter].width = max(
            18, len(label) + 3, 44 if label in ("Description", "Comments", "Comment") else 23
        )
    if sheet.max_row > len(rows) + 1:
        sheet.delete_rows(len(rows) + 2, sheet.max_row - len(rows) - 1)
    for n, row in enumerate(rows, 2):
        for i, v in enumerate(row, 1):
            cell = sheet.cell(n, i)
            if not _same(cell.value, v):
                cell.value = v
                if isinstance(v, str):
                    cell.data_type = "s"
            if isinstance(v, datetime):
                cell.number_format = "yyyy-mm-dd hh:mm:ss"
            if header[i - 1].startswith("Amount "):
                cell.number_format = "#,##0.00######"
    if name == "Spendings":
        _dropdowns(book, sheet, rows)
    return True


def _dropdowns(book: Any, sheet: Any, rows: list[Row]) -> None:
    sheet.column_dimensions["J"].hidden = True
    lists = book["_lists"] if "_lists" in book.sheetnames else book.create_sheet("_lists")
    lists.sheet_state = "hidden"
    sheet.data_validations.dataValidation = []
    for i, col in enumerate("CDE", 2):
        options = sorted({str(r[i]) for r in rows if r[i]})
        if not options:
            continue
        for n, value in enumerate(options, 1):
            lists[f"{col}{n}"] = value
        rule = DataValidation(
            type="list", formula1=f"'_lists'!${col}$1:${col}${len(options)}", allow_blank=True
        )
        sheet.add_data_validation(rule)
        rule.add(f"{col}2:{col}1048576")


def _version(path: Path) -> tuple[int, int] | None:
    if any(
        (path.parent / name).exists() for name in ("~$" + path.name, ".~lock." + path.name + "#")
    ):
        raise RuntimeError(f"Workbook locked: {path}")
    if not path.exists():
        return None
    stat = path.stat()
    return stat.st_mtime_ns, stat.st_size


def _reports(
    db: duckdb.DuckDBPyConnection,
) -> tuple[dict[int, list[Row]], dict[int, list[Row]], list[str], list[Row], str]:
    spending: dict[int, list[Row]] = defaultdict(list)
    pnl: dict[int, list[Row]] = defaultdict(list)
    for r in db.execute(
        """select transacted_at, platform_name, expense_type, category,
        subcategory, description, amount_rub, amount_usd, comment, movement_id
        from prod_integration_mart.view_transactions order by transacted_at, movement_id"""
    ).fetchall():
        spending[r[0].year].append(r)
    events = db.execute(
        """select * exclude(event_id) from prod_integration_mart.view_pnl_events
        order by transacted_at desc,portfolio,instrument,seq desc"""
    )
    columns = [c[0] for c in events.description]
    for r in events.fetchall():
        pnl[r[columns.index("transacted_at")].year].append(r)
    rate = db.execute(
        """
        select rate_dt,rate_rub from prod_core.dim_exchange_rate
        where currency_cd='USD' order by rate_dt desc limit 1
    """
    ).fetchone()
    if not rate or not rate[1]:
        raise ValueError("Missing USD valuation rate")
    assets = db.execute(
        """select type,platform_name,category,description,amount_currency,currency,
        coalesce(amount_rub,round(amount_usd * ?,2)),coalesce(amount_usd,amount_rub / ?),apy_pct,source,comments
        from prod_integration_mart.view_assets order by platform_name, category, description, currency, amount_currency""",
        [rate[1], rate[1]],
    ).fetchall()
    if not assets or not spending:
        raise ValueError("Empty finance report, refusing to overwrite the previous export")
    return spending, pnl, columns, assets, rate[0].isoformat()


def _discover(root: Path, archive: Path) -> dict[int, Path]:
    paths: dict[int, Path] = {}
    for folder in (root, archive):
        for p in folder.glob("Finance [0-9][0-9][0-9][0-9].xlsx"):
            y = int(p.stem[-4:])
            if y in paths:
                raise ValueError(f"Duplicate finance workbook for {y}")
            paths[y] = p
    return paths


def _initial_rows(root: Path, paths: dict[int, Path]) -> tuple[dict[int, list[Row]], list[Row]]:
    legacy: dict[int, list[Row]] = defaultdict(list)
    manual = []
    if not paths:
        for file in ("previous_year_transactions.csv", "current_year_transactions.csv"):
            for row in _legacy(root / "src" / file, SPENDING[:-1]):
                legacy[row[0].year].append(row)
        manual = [r for r in _legacy(root / "src/assets.csv", ASSETS) if r[9] != MANAGED]
    return legacy, manual


def _stage(book: Any, tmp: Path, root: Path) -> None:
    book.save(tmp)
    with ZipFile(tmp) as z:
        if z.testzip():
            raise ValueError(f"Invalid workbook: {tmp.name}")
    # Keep files created by the Docker worker editable by the vault owner.
    if hasattr(os, "geteuid") and os.geteuid() == 0:
        owner = root.stat()
        os.chown(tmp, owner.st_uid, owner.st_gid)


def publish(db: duckdb.DuckDBPyConnection, root: Path, year: int) -> dict[str, int]:
    """Validate all years before publishing any workbook."""
    archive = root / "Archive"
    archive.mkdir(exist_ok=True)
    paths = _discover(root, archive)
    spending, pnl, columns, assets, valuation = _reports(db)
    legacy, manual = _initial_rows(root, paths)
    years = sorted({year, *paths, *spending, *pnl, *legacy})
    versions = {p: _version(p) for p in paths.values()}
    staged = []
    counts = {}
    with TemporaryDirectory(dir=root) as temp:
        for y in years:
            target = (archive if y < year else root) / f"Finance {y}.xlsx"
            source = paths.get(y, target)
            versions.setdefault(target, None)
            book = load_workbook(source) if y in paths else Workbook()
            if y not in paths:
                book.remove(book.active)
            existing = _rows(book, "Spendings", SPENDING) if paths else legacy[y]
            movements = _merge(spending[y], existing, not paths)
            if any(row[0].year != y for row in movements):
                raise ValueError(f"Misplaced transaction in {source}")
            changed = _write(book, "Spendings", SPENDING, movements)
            if "Assets" in book.sheetnames:
                manual = [r for r in _rows(book, "Assets", ASSETS) if r[9] != MANAGED]
            if y == year:
                changed |= _write(book, "Assets", ASSETS, manual + assets)
                counts["assets"] = len(manual) + len(assets)
                changed |= _write(book, "_meta", ["valuation_date"], [(valuation,)])
                book["_meta"].sheet_state = "hidden"
            changed |= _write(book, "PnL", columns, pnl[y])
            counts[f"spendings_{y}"] = len(movements)
            counts[f"pnl_{y}"] = len(pnl[y])
            if changed:
                tmp = Path(temp) / target.name
                _stage(book, tmp, root)
                staged.append((tmp, target, source))
            elif source != target:
                staged.append((source, target, source))
            book.close()
        for path, version in versions.items():
            if _version(path) != version:
                raise RuntimeError(f"Workbook changed during export: {path}")
        for tmp, target, source in staged:
            tmp.replace(target)
            if source not in (target, tmp):
                source.unlink()
    return counts
