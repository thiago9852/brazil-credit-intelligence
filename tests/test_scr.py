import json
from decimal import Decimal

import pytest

from src.ingestion import scr
from src.validation.scr import BALANCE_FIELDS, InvalidResponse, audit_rows, months, parse_response, validate_coverage


@pytest.fixture
def record():
    return {
        **dict.fromkeys(BALANCE_FIELDS, 0),
        "DATA_BASE": 202501,
        "CLIENTE": "PF",
        "ESTADO": "SP",
        "SUB_REGIAO": "01",
        "MODALIDADE": "Habitacional",
        "RISCO": None,
        "OPERACOES": 8,
        "CARTEIRA": 10.01,
        "A_VENCER_ATE_90_DIAS": 7.02,
        "VENCIDO_ACIMA_DE_15_DIAS": 2.99,
    }


def body(*records, **metadata):
    return json.dumps({"value": list(records), **metadata}).encode()


def test_exact_decimal_reconciliation(record):
    rows = parse_response(body(record), 202501)
    assert rows[0]["CARTEIRA"] == Decimal("10.01")
    assert rows[0]["SUB_REGIAO"] == "01"
    result = audit_rows(rows)
    assert result["reconciliation"]["exact_rows"] == 1
    assert result["reconciliation"]["net"] == 0


@pytest.mark.parametrize(
    ("field", "value"),
    [("DATA_BASE", "202501"), ("DATA_BASE", 202502), ("OPERACOES", True),
     ("OPERACOES", 2.0), ("CARTEIRA", "10.01"), ("CARTEIRA", float("nan")),
     ("CARTEIRA", None), ("CLIENTE", None), ("SUB_REGIAO", 1), ("RISCO", 1)],
)
def test_incompatible_types_and_month(record, field, value):
    record[field] = value
    with pytest.raises(InvalidResponse, match=field):
        parse_response(body(record), 202501)


@pytest.mark.parametrize("change", ["missing", "extra"])
def test_schema(record, change):
    if change == "missing":
        del record["RISCO"]
    else:
        record["EXTRA"] = 1
    with pytest.raises(InvalidResponse, match="Campos"):
        parse_response(body(record), 202501)


@pytest.mark.parametrize("payload", [b"<html>", b"{}", b"[]", b'{"value":[]}', b'{"value":{}}', b'{"error":{}}'])
def test_invalid_or_empty_response(payload):
    with pytest.raises(InvalidResponse):
        parse_response(payload, 202501)


@pytest.mark.parametrize("metadata", [{"@odata.nextLink": "next"}, {"@odata.count": 2}])
def test_partial_response(record, metadata):
    with pytest.raises(InvalidResponse, match="truncada"):
        parse_response(body(record, **metadata), 202501)


def test_key_missing_and_risk_labels(record):
    rows = parse_response(body(record, record, {**record, "RISCO": "N/D"}, {**record, "RISCO": ""}), 202501)
    result = audit_rows(rows)
    assert result["duplicate_keys"] == [[202501, "PF", "SP", "01", "Habitacional", None, 2]]
    assert result["grains_without_risk"] == 1
    assert result["missing"] == {"RISCO": 3}
    assert result["categories"]["RISCO"] == [
        {"value": None, "rows": 2}, {"value": "N/D", "rows": 1}, {"value": "", "rows": 1}
    ]


def test_negative_balances_and_residual(record):
    record["VENCIDO_ACIMA_DE_15_DIAS"] = -0.01
    result = audit_rows(parse_response(body(record), 202501))
    assert result["negatives"] == {"VENCIDO_ACIMA_DE_15_DIAS": 1}
    assert result["reconciliation"]["net"] == Decimal("3.00")
    assert result["reconciliation"]["rows_above_0_04"] == 1


def test_temporal_coverage():
    expected = months(202001, 202608)
    assert len(expected) == 80
    assert expected[11:13] == [202012, 202101]
    validate_coverage(dict.fromkeys(expected), expected)
    with pytest.raises(InvalidResponse, match=r"202608.*202609"):
        validate_coverage(dict.fromkeys([*expected[:-1], 202609]), expected)


def test_immutable_versions_and_offline_audit(record, tmp_path, monkeypatch):
    revisions = iter((body(record), body({**record, "OPERACOES": 9})))
    monkeypatch.setattr(scr, "request_month", lambda _: next(revisions))
    original = scr.recover_month(tmp_path, 202501, False, False)
    same = scr.recover_month(tmp_path, 202501, False, True)
    revised = scr.recover_month(tmp_path, 202501, True, False)
    assert same["sha256"] == original["sha256"]
    assert revised["sha256"] != original["sha256"]
    assert (tmp_path / original["path"]).read_bytes() == body(record)
    assert (tmp_path / revised["path"]).read_bytes() == body({**record, "OPERACOES": 9})


def test_invalid_response_is_not_archived(tmp_path, monkeypatch):
    monkeypatch.setattr(scr, "request_month", lambda _: b'{"value":[]}')
    with pytest.raises(InvalidResponse, match="vazia"):
        scr.recover_month(tmp_path, 202501, False, False)
    assert list(tmp_path.rglob("*.json")) == []


def test_existing_file_is_not_replaced(tmp_path):
    path = tmp_path / "example.json"
    scr.write_once(path, b"original")
    scr.write_once(path, b"original")
    with pytest.raises(ValueError, match="divergente"):
        scr.write_once(path, b"revisado")
    assert path.read_bytes() == b"original"
