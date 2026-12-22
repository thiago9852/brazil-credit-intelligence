from decimal import Decimal

import pyarrow as pa
import pytest

from src.transformation.silver import transform_rows
from src.validation.scr import BALANCE_FIELDS, InvalidResponse


def sample(month=202501, risk=None, **overrides):
    return {
        **dict.fromkeys(BALANCE_FIELDS, Decimal("0.00")),
        "DATA_BASE": month, "CLIENTE": "PF", "ESTADO": "NI", "SUB_REGIAO": "NI",
        "MODALIDADE": "Não Identificado", "RISCO": risk, "OPERACOES": 0,
        "CARTEIRA": Decimal("12345678901234567890.13"), "A_VENCER_ATE_90_DIAS": Decimal("0.02"),
        **overrides,
    }


def test_exact_decimal_and_methodological_alert():
    table, quality = transform_rows([sample()], 202501, "example")
    assert table["CARTEIRA"].type == pa.decimal128(34, 2)
    assert table["CARTEIRA"][0].as_py() == Decimal("12345678901234567890.13")
    assert table["DIFERENCA_CARTEIRA"][0].as_py() == Decimal("12345678901234567890.11")
    assert table["RESIDUO_ACIMA_0_04"].to_pylist() == [True]
    assert table["RISCO"].to_pylist() == [None]
    assert table["SUB_REGIAO"].to_pylist() == ["NI"]
    assert table["MODALIDADE"].to_pylist() == ["Não Identificado"]
    assert table["DATA"][0].as_py().isoformat() == "2025-01-01"
    assert quality["geo_not_identified"] == quality["residual_above_0_04"] == quality["risk_null"] == 1


def test_preserves_nd_and_flags_unexpected_risk_era():
    table, quality = transform_rows([sample(202601, "N/D"), sample(202601, None)], 202601, "example")
    assert table["RISCO"].to_pylist() == ["N/D", None]
    assert quality["risk_outside_expected_era"] == 1


@pytest.mark.parametrize("field,value", [
    ("CLIENTE", "XX"), ("ESTADO", ""), ("SUB_REGIAO", "1"), ("MODALIDADE", "Nova"),
    ("RISCO", ""), ("OPERACOES", -1), ("CARTEIRA", Decimal("-0.01")),
])
def test_invalid_domain_or_negative_is_critical(field, value):
    with pytest.raises(InvalidResponse, match=field):
        transform_rows([sample(**{field: value})], 202501, "example")


def test_duplicate_key_with_null_risk_is_critical():
    with pytest.raises(InvalidResponse, match="duplicada"):
        transform_rows([sample(), sample()], 202501, "example")


def test_decimal_scale_rejects_rounding():
    with pytest.raises(pa.ArrowInvalid):
        transform_rows([sample(CARTEIRA=Decimal("1.001"))], 202501, "example")
