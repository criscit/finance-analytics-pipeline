# datacontract_io/readers.py
from __future__ import annotations

from typing import Protocol

import pandas as pd

from .cleaning import clean_df
from .contracts import DataContract


class Reader(Protocol):
    def read(self, path: str) -> pd.DataFrame: ...


class BaseReader:
    def __init__(self, contract: DataContract):
        self.contract = contract

    # ---------- Core I/O ----------
    def _read_raw(self, path: str) -> pd.DataFrame:
        fmt = (self.contract.format or "").upper()
        if fmt == "CSV":
            read_fn = pd.read_csv
            read_kwargs = {
                "dtype": str,
                "encoding": self.contract.encoding,
                "delimiter": self.contract.csv_delimiter(),
            }
        elif fmt == "XLSX":
            read_fn = pd.read_excel
            # encoding/delimiter do not apply to Excel
            read_kwargs = {"dtype": str}
        else:
            raise ValueError(f"Unsupported format: {self.contract.format}")

        # If there are N non-data rows before the header, skip them,
        # then set header=0 so the next row becomes the header.
        if self.contract.skip_header_rows > 0:
            read_kwargs["skiprows"] = self.contract.skip_header_rows
        read_kwargs["header"] = 0

        return read_fn(path, **read_kwargs)

    # ---------- Column normalization & cleaning ----------
    def _normalize_columns_by_index(self, df: pd.DataFrame) -> pd.DataFrame:
        if self.contract.dataset == "t_bank_transactions":
            return self._normalize_t_bank(df)
        if self.contract.dataset == "bybit_withdrawals":
            # Bybit may insert expectedBroadcastAt before price_usd.
            expected = self.contract.expected_columns()
            fields = df.drop(columns=["expectedBroadcastAt"], errors="ignore")
            if set(fields.columns) != set(expected):
                raise ValueError(f"Unknown Bybit withdrawal columns: {list(fields.columns)}")
            return fields[expected]
        # Safer check: explicitly test for None (not truthiness)
        if any(c.source_column_index is not None for c in self.contract.columns):
            cols = [
                col.lstrip("\ufeff") if isinstance(col, str) else col  # strip BOM if present
                for col in df.columns
            ]
            for c in self.contract.columns:
                if c.source_column_index is None:
                    continue
                src_pos = int(c.source_column_index)  # contract is 0-based
                if not (0 <= src_pos < len(cols)):
                    raise ValueError(
                        f"source_column_index out of range for column {c.name} "
                        f"(got index {c.source_column_index}, have {len(cols)} columns)"
                    )
                # Rename by position (does not rely on possibly duplicated/dirty header text)
                cols[src_pos] = c.name
            df.columns = cols
        return df

    def _normalize_t_bank(self, df: pd.DataFrame) -> pd.DataFrame:
        """Match both T-Bank layouts by header before any positional renaming."""
        expected = self.contract.expected_columns()
        if set(df.columns) == set(expected):
            return df[expected]

        layout = self.contract.metadata["account_export"]
        aliases = layout["aliases"]
        required = (set(expected) - set(layout["absent"]) - set(aliases.values())) | set(aliases)
        missing = required - set(df.columns)
        unexpected = set(df.columns) - required - set(layout["extra"])
        if missing or unexpected:
            raise ValueError(
                f"Unknown T-Bank export: missing={sorted(missing)}, unexpected={sorted(unexpected)}"
            )

        result = df.rename(columns=aliases).reindex(columns=expected)
        result["Статус"] = result["Статус"].replace(layout["statuses"])
        return result

    def _post_process(self, df: pd.DataFrame) -> pd.DataFrame:
        """Post-process: normalize columns, clean data, then apply footer skip."""
        df = self._normalize_columns_by_index(df)
        important = [c.name for c in self.contract.columns]
        df = clean_df(df, important_cols=important)

        # Apply footer skip AFTER cleaning
        n_footer = int(getattr(self.contract, "skip_footer_rows", 0) or 0)
        if n_footer > 0:
            n = len(df)
            df = df.iloc[0:0] if n_footer > n else df.iloc[: n - n_footer]

        return df

    # ---------- Public API ----------
    def read(self, path: str) -> pd.DataFrame:
        return self._post_process(self._read_raw(path))


# Keep class names for compatibility; they inherit the unified logic.
class CSVReader(BaseReader):
    pass


class ExcelReader(BaseReader):
    def read(self, path: str) -> pd.DataFrame:
        """Read the account currency before skipping the statement header."""
        cell = self.contract.metadata.get("account_currency_cell")
        if not cell:
            return super().read(path)

        with pd.ExcelFile(path, engine="openpyxl") as workbook:
            value = workbook.book.worksheets[0][cell].value
            label = str(value).rsplit(",", 1)[-1].strip().casefold()
            currency = self.contract.metadata["account_currencies"].get(label)
            if not currency:
                raise ValueError(f"Missing or unsupported account currency in {cell}")
            df = workbook.parse(skiprows=self.contract.skip_header_rows, dtype=str)

        # A constant currency must not turn empty rows into transactions.
        if len(df.columns) != len(self.contract.columns) - 1 or "account_currency" in df:
            raise ValueError("Unexpected column layout in account statement")
        df["account_currency"] = pd.NA
        result = self._post_process(df)
        return result.assign(account_currency=currency)


def make_reader(contract: DataContract) -> BaseReader:
    fmt = (contract.format or "").upper()
    if fmt == "CSV":
        return CSVReader(contract)
    if fmt == "XLSX":
        return ExcelReader(contract)
    raise ValueError(f"Unsupported format: {contract.format}")
