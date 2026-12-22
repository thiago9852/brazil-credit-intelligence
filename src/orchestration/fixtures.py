"""Respostas sintéticas para o ambiente de testes isolado.

As linhas respeitam os contratos da origem e os testes dbt vigentes, inclusive o mapeamento
geográfico de sub-regiões que abrangem mais de uma UF. Não representam dados reais.
"""

from __future__ import annotations

from typing import Any

from src.validation.scr import BALANCE_FIELDS

UNAVAILABLE_MONTHS = frozenset({202610})
GEOGRAPHY = (("SP", "01"), ("AP", "68"), ("PA", "68"), ("AC", "69"), ("AM", "69"), ("RR", "69"),
             ("DF", "72"), ("GO", "72"), ("DF", "73"), ("GO", "73"), ("GO", "76"), ("RO", "76"))


def risk_for(month: int) -> str | None:
    return "AA-C" if month < 202501 else None if month < 202601 else "N/D"


def scr_rows(month: int, scenario: str = "baseline") -> list[dict[str, Any]]:
    if month in UNAVAILABLE_MONTHS:
        return []
    operations = {"revision": 2, "invalid": -1}.get(scenario, 1)
    return [{**dict.fromkeys(BALANCE_FIELDS, 0), "DATA_BASE": month, "CLIENTE": "PF", "ESTADO": state,
             "SUB_REGIAO": region, "MODALIDADE": "Habitacional", "RISCO": risk_for(month),
             "OPERACOES": operations} for state, region in GEOGRAPHY]
