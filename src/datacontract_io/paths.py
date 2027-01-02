# datacontract_io/paths.py
import os
from datetime import date
from pathlib import Path

from .contracts import DataContract


def env(name: str, default: str) -> str:
    return os.environ.get(name, default)


def resolve_parquet_path(contract: DataContract, *, ds: str | None = None) -> str:
    base = env("DATA_WAREHOUSE_DIR", "data/warehouse")
    schema = contract.target_table.schema
    name = contract.target_table.name
    ds = ds or date.today().isoformat()
    # e.g., data/warehouse/prod_raw/bakai_transactions/ds=2025-10-10/
    return str(Path(base) / schema / name / f"ds={ds}")


def resolve_raw_parquet_path(table_name: str, *, md5_hash: str | None = None) -> str:
    """
    Resolve path for raw parquet files before DuckDB ingestion.

    Args:
        table_name: Target table name
        md5_hash: MD5 hash of source file content. If provided, returns full file path.
                  If None, returns directory path.

    Returns:
        Full file path if md5_hash provided, otherwise directory path
        e.g., /app/data/raw/t_bank_transactions/abc123def456.parquet
    """
    dir_path = Path(env("DATA_RAW_DIR", "/app/data/raw")) / table_name

    if md5_hash:
        return str(dir_path / f"{md5_hash}.parquet")
    return str(dir_path)


def resolve_contract_path(table_name: str) -> str:
    """
    Resolve path to data contract YAML file.

    Uses DATA_CONTRACTS_PATH or the project contracts directory.

    Args:
        table_name: Name of the table (e.g., 't_bank_transactions')

    Returns:
        Full path to contract YAML file (e.g., /app/data/contracts/t_bank_transactions.yaml)
    """
    contracts_dir = os.getenv("DATA_CONTRACTS_PATH", "/app/data/contracts")
    return str(Path(contracts_dir) / f"{table_name}.yaml")
