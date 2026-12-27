"""Verify withdrawal exports with both Bybit header layouts."""

from pathlib import Path

import pytest

from src.datacontract_io.contracts import DataContract
from src.datacontract_io.readers import make_reader


@pytest.mark.unit
@pytest.mark.parametrize("with_broadcast", [False, True])
def test_bybit_withdrawal_columns(tmp_path: Path, with_broadcast: bool) -> None:
    """Keep prices, statuses and fees aligned when Bybit adds a broadcast field."""
    contract = DataContract.from_yaml("data/contracts/bybit_withdrawals.yaml")
    columns = list(contract.expected_columns())
    if with_broadcast:
        columns.insert(4, "expectedBroadcastAt")
    path = tmp_path / "withdrawals.csv"
    values = {
        "expectedBroadcastAt": "0",
        "price_usd": "1",
        "status": "success",
        "withdrawFee": "0.2",
    }
    path.write_text(
        ",".join(columns) + "\n" + ",".join(values.get(name, name) for name in columns),
        encoding="utf-8",
    )
    result = make_reader(contract).read(str(path))
    assert list(result) == contract.expected_columns()
    assert result.iloc[0].to_dict() == {name: values.get(name, name) for name in result}
