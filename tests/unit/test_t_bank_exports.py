"""Verify T-Bank exports before column order can affect ingestion."""

from pathlib import Path

import pandas as pd
import pytest

from src.datacontract_io.contracts import DataContract
from src.datacontract_io.readers import make_reader


@pytest.mark.unit
def test_t_bank_account_and_legacy_exports(tmp_path: Path) -> None:
    """Map reordered account fields and keep operations excluded from bank analytics."""
    contract = DataContract.from_yaml("data/contracts/t_bank_transactions.yaml")
    reader = make_reader(contract)
    path = tmp_path / "operations.csv"
    path.write_text(
        "Имя счёта;Номер карты;Дата операции;Сумма операции;Валюта операции;"
        "Сумма в валюте счёта;Валюта счёта;Статус;Категория по-умолчанию;"
        "Ваша категория;MCC;Описание;Сообщение;Округление;Сумма операции с округлением;"
        "Бонусы (включая кэшбэк);Учёт в аналитике\n"
        "Test;*1234;01.01.2026 10:00:00;-1,00;USD;-90,00;RUB;Ок;Food;Custom;"
        "1234;Shop;;0,00;-90,00;3,00;Нет\n",
        encoding="utf-8-sig",
    )
    result = reader.read(str(path))
    assert list(result) == contract.expected_columns()
    row = result.iloc[0]
    assert row["Дата операции"] == "01.01.2026 10:00:00"
    assert row["Статус"] == "OK"
    assert row["Категория"] == "Food"
    assert row["Сумма операции"] == "-1,00"
    assert row["Сумма платежа"] == "-90,00"
    assert row["Валюта платежа"] == "RUB"
    assert pd.isna(row["Дата платежа"])
    assert pd.isna(row["Кэшбэк"])

    result.iloc[:, ::-1].to_csv(path, sep=";", index=False)
    pd.testing.assert_frame_equal(reader.read(str(path)), result, check_dtype=False)

    result.rename(columns={"Дата операции": "Unknown"}).to_csv(path, sep=";", index=False)
    with pytest.raises(ValueError, match="Unknown T-Bank export"):
        reader.read(str(path))
