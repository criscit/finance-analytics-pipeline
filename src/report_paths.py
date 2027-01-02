"""Resolve the vault destination on the host and in Compose."""

import os
from pathlib import Path

from dotenv import dotenv_values

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _directory(container_key: str, host_key: str) -> Path:
    location = os.getenv(container_key) or os.getenv(host_key)
    if not location:
        location = dotenv_values(PROJECT_ROOT / ".env").get(host_key)
    if not location:
        raise ValueError(f"Set {host_key} in .env")
    path = (PROJECT_ROOT / Path(location).expanduser()).resolve()
    if not path.is_dir():
        raise FileNotFoundError(f"Report directory is unavailable: {path}")
    return path


def obsidian_dir() -> Path:
    """Return the existing destination for annual reports."""
    return _directory("FINANCE_OBSIDIAN_DIR", "FINANCE_OBSIDIAN_DIR_HOST")


def finance_dir() -> Path:
    """Return the input and archive root for local statements."""
    return _directory("FINANCE_DATA_DIR_CONTAINER", "FINANCE_DIR_HOST")
