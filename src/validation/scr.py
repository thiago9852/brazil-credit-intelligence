"""Contrato estrutural e diagnóstico mensal do SCR por sub-região."""

import json
from collections import Counter, defaultdict
from datetime import date
from decimal import Decimal
from typing import Any

KEY_FIELDS = ("DATA_BASE", "CLIENTE", "ESTADO", "SUB_REGIAO", "MODALIDADE", "RISCO")
TEXT_FIELDS = KEY_FIELDS[1:]
BALANCE_FIELDS = (
    "CARTEIRA",
    "A_VENCER_ATE_90_DIAS",
    "A_VENCER_DE_91_A_360_DIAS",
    "A_VENCER_DE_361_A_1080_DIAS",
    "A_VENCER_DE_1081_A_1800_DIAS",
    "A_VENCER_DE_1801_A_5400_DIAS",
    "A_VENCER_ACIMA_DE_5400_DIAS",
    "VENCIDO_ACIMA_DE_15_DIAS",
)
FIELDS = {*KEY_FIELDS, "OPERACOES", *BALANCE_FIELDS}
PAGE_LIMIT = 10000


class InvalidResponse(ValueError):
    """Resposta incompatível com o recorte ou esquema esperado."""


class EmptyResponse(InvalidResponse):
    """Competência sem linhas em uma resposta OData válida."""


def months(start: int, end: int) -> list[int]:
    first, last = (date(*divmod(value, 100), 1) for value in (start, end))
    if first > last:
        raise ValueError("A competência inicial deve preceder ou igualar a final")
    return [
        year * 100 + month
        for year in range(first.year, last.year + 1)
        for month in range(1, 13)
        if start <= year * 100 + month <= end
    ]


def validate_coverage(results: dict[int, Any], expected: list[int]) -> None:
    missing = sorted(set(expected) - results.keys())
    unexpected = sorted(results.keys() - set(expected))
    if missing or unexpected:
        raise InvalidResponse(f"Cobertura inválida. Ausentes={missing}, inesperadas={unexpected}")


def parse_response(body: bytes, month: int) -> list[dict[str, Any]]:
    try:
        payload = json.loads(body, parse_float=Decimal)
    except (ValueError, UnicodeError) as exc:
        raise InvalidResponse("Resposta não é JSON válido") from exc
    if not isinstance(payload, dict) or "error" in payload:
        raise InvalidResponse("Envelope inválido ou erro OData")
    rows = payload.get("value")
    if not isinstance(rows, list):
        raise InvalidResponse("Resposta vazia ou sem lista value")
    if (payload.get("@odata.nextLink") or len(rows) >= PAGE_LIMIT
            or payload.get("@odata.count", len(rows)) != len(rows)):
        raise InvalidResponse("Resposta paginada ou possivelmente truncada")
    if not rows:
        raise EmptyResponse("Resposta vazia")
    for index, row in enumerate(rows, start=1):
        try:
            validate_row(row, month)
        except InvalidResponse as exc:
            raise InvalidResponse(f"{month}, registro {index}: {exc}") from exc
    return rows


def validate_row(row: Any, month: int) -> None:
    if not isinstance(row, dict) or row.keys() != FIELDS:
        raise InvalidResponse("Campos divergentes do esquema esperado")
    if type(row["DATA_BASE"]) is not int or row["DATA_BASE"] != month:
        raise InvalidResponse("DATA_BASE inválida ou fora da competência solicitada")
    for field in TEXT_FIELDS:
        value = row[field]
        if field == "RISCO" and value is None:
            continue
        if not isinstance(value, str):
            raise InvalidResponse(f"{field} deve ser texto")
    if type(row["OPERACOES"]) is not int:
        raise InvalidResponse("OPERACOES deve ser inteiro")
    for field in BALANCE_FIELDS:
        value = row[field]
        if type(value) is not int and not (isinstance(value, Decimal) and value.is_finite()):
            raise InvalidResponse(f"{field} deve ser número decimal finito")


def audit_rows(rows: list[dict[str, Any]]) -> dict[str, Any]:
    keys = Counter()
    grains = Counter()
    missing = Counter()
    negatives = Counter()
    scales = Counter()
    differences = Counter()
    groups = {field: Counter() for field in TEXT_FIELDS}
    totals = Counter()
    client_totals = defaultdict(Decimal)
    for row in rows:
        key = tuple(row[field] for field in KEY_FIELDS)
        keys[key] += 1
        grains[key[:-1]] += 1
        for field, categories in groups.items():
            value = row[field]
            categories[value] += 1
            if value is None or not value.strip():
                missing[field] += 1
        for field in (*BALANCE_FIELDS, "OPERACOES"):
            value = row[field]
            totals[field] += value
            if value < 0:
                negatives[field] += 1
            if field in BALANCE_FIELDS:
                scales[max(0, -Decimal(value).as_tuple().exponent)] += 1
        client_totals[row["CLIENTE"]] += row["CARTEIRA"]
        residual = row["CARTEIRA"] - sum(row[field] for field in BALANCE_FIELDS[1:])
        differences[residual] += 1
    duplicate_keys = [list(key) + [count] for key, count in keys.items() if count > 1]
    return {
        "rows": len(rows),
        "duplicate_keys": duplicate_keys,
        "grains_without_risk": len(grains),
        "grains_with_multiple_rows": sum(count > 1 for count in grains.values()),
        "missing": dict(missing),
        "negatives": dict(negatives),
        "categories": {
            field: [{"value": value, "rows": count} for value, count in categories.items()]
            for field, categories in groups.items()
        },
        "financial_decimal_places": dict(scales),
        "totals": dict(totals),
        "portfolio_by_client": dict(client_totals),
        "reconciliation": {
            "exact_rows": differences[0],
            "nonzero_rows": len(rows) - differences[0],
            "rows_above_0_04": sum(count for diff, count in differences.items() if abs(diff) > Decimal("0.04")),
            "minimum": min(differences),
            "maximum": max(differences),
            "net": sum(diff * count for diff, count in differences.items()),
            "absolute_sum": sum(abs(diff) * count for diff, count in differences.items()),
        },
    }
