"""Freeze reviewed Spendings labels against existing movement IDs before migration."""

import argparse
import csv
import json
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb


def key(time: Any, platform: str, rub: float, usd: float) -> tuple[datetime, str, float, float]:
    """Use Sheets wall time and displayed precision only for this one-time reconciliation."""
    if isinstance(time, float | int):
        time = datetime(1899, 12, 30) + timedelta(seconds=round(time * 86400))
    elif isinstance(time, str):
        time = datetime.fromisoformat(time)
    return time.replace(microsecond=0), platform, round(rub, 2), round(usd, 2)


def reconcile(sheet: list[list[Any]], movements: list[tuple[Any, ...]]) -> list[tuple[Any, ...]]:
    """Reject missing rows and indistinguishable duplicates with conflicting labels."""
    labels = defaultdict(list)
    groups = defaultdict(list)
    for row in sheet:
        labels[key(row[0], row[1], row[6], row[7])].append((*row[2:6], (row[8:] or [""])[0]))
    for time, platform, rub, usd, *details in movements:
        groups[key(time, platform, rub, usd)].append(details)
    if labels.keys() != groups.keys():
        raise ValueError("Unmatched Spendings or warehouse movements")
    result = []
    for group, rows in groups.items():
        choices = labels[group]
        if len(choices) != len(rows):
            raise ValueError("Movement multiplicity mismatch")
        for movement_id, category, raw, displayed in rows:
            matches = set(choices) if len(rows) == 1 else {x for x in choices if x[3] == displayed}
            if len(matches) != 1:
                raise ValueError(f"Ambiguous labels for movement {movement_id}")
            label = matches.pop()
            choices.remove(label)
            result.append((movement_id, group[1], category, raw, *label))
    return sorted(result)


def main() -> None:
    """Create a new private CSV without replacing previously reviewed labels."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("snapshot", type=Path)
    parser.add_argument("warehouse", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--since", required=True, type=datetime.fromisoformat)
    args = parser.parse_args()
    sheet = json.loads(args.snapshot.read_text(encoding="utf-8"))["UNFORMATTED_VALUE"][0]
    with duckdb.connect(str(args.warehouse), read_only=True) as db:
        rows = db.execute(
            """select t.transacted_at, t.platform_name, t.amount_rub, t.amount_usd,
                      t.movement_id, l.category, l.description, t.description
               from prod_integration_mart.view_transactions t
               join prod_integration_mart.view_transaction_legs l using (movement_id)
               where t.transacted_at >= ?""",
            [args.since],
        ).fetchall()
    result = reconcile(sheet[1:], rows)
    with args.output.open("x", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(
            "movement_id platform_name source_category source_description expense_type "
            "category subcategory description comment".split()
        )
        writer.writerows(result)


if __name__ == "__main__":
    main()
