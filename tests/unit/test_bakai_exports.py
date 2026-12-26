"""Verify Bakai statement header parsing independently of filenames."""

from pathlib import Path

import pytest
from openpyxl import Workbook

from src.datacontract_io.contracts import DataContract
from src.datacontract_io.readers import make_reader


@pytest.mark.parametrize(
    ("label", "code"),
    [("сом", "KGS"), ("доллар США", "USD"), ("EUR", None), (None, None)],
)
def test_bakai_statement_currency(tmp_path: Path, label: str | None, code: str | None) -> None:
    """Keep only transaction rows and reject unrecognized currencies."""
    contract = DataContract.from_yaml("data/contracts/bakai_transactions.yaml")
    path = tmp_path / "usd statement.xlsx"
    workbook = Workbook()
    sheet = workbook.active
    sheet["B7"] = f"0000000000000000, {label}" if label else None
    sheet["A17"] = "Document"
    sheet["G17"] = "Rate"
    sheet.append(["1", "01.01.2026 10:00:00", None, "20", None, "Shop"])
    sheet.append([None])
    for _ in range(contract.skip_footer_rows):
        sheet.append(["Footer"])
    workbook.save(path)
    reader = make_reader(contract)
    if code is None:
        with pytest.raises(ValueError, match="currency in B7"):
            reader.read(str(path))
        return
    df = reader.read(str(path))
    assert list(df) == contract.expected_columns()
    assert df["account_currency"].tolist() == [code]
    assert df["Дебет"].tolist() == ["20"]
