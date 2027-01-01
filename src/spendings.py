"""Reconcile the nine visible Spendings columns with private movement IDs."""

import json
from collections import Counter
from hashlib import sha256

from src.utils import parse_date_string


def _signature(row: list[str]) -> str:
    """Match the first export by wall time, platform and signed displayed amounts."""
    instant = parse_date_string(row[0])
    if instant is None:
        raise ValueError("Invalid Spendings timestamp")
    amounts = [round(float(value), 2) or 0 for value in row[6:8]]
    key = [instant.replace(microsecond=0).isoformat(), row[1], *amounts]
    return sha256(json.dumps(key).encode()).hexdigest()


def plan_spendings(
    movements: list[list[str]], existing: list[list[str]], previous: dict[str, str]
) -> tuple[list[list[str]], dict[str, str]]:
    """Consume known IDs first, preserve manual rows and catch corrections before writing."""
    available = Counter(_signature(row) for row in existing)
    current = previous.copy()
    pending = []
    seen = set()
    for row in sorted(movements, key=lambda x: (x[-1] not in previous, x[0], x[-1])):
        movement_id = row[-1]
        if not movement_id or movement_id in seen:
            raise ValueError("Missing or repeated movement ID")
        seen.add(movement_id)
        signature = _signature(row)
        if movement_id in previous and (
            previous[movement_id] != signature or not available[signature]
        ):
            raise ValueError(f"Review corrected or removed Spendings movement {movement_id}")
        if available[signature]:
            available[signature] -= 1
        else:
            # Keep missing labels blank for keyboard navigation in Sheets.
            labels = ["" if value == "NONE" else value for value in row[2:5]]
            pending.append([*row[:2], *labels, *row[5:-1]])
        current[movement_id] = signature
    return pending, current
