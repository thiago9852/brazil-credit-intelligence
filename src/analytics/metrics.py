"""Contrato de elegibilidade dos produtos analíticos."""

import json
from pathlib import Path
from typing import Collection

CATALOG = Path(__file__).resolve().parents[2] / "analytics/metrics.v1.yaml"
if not CATALOG.is_file():
    CATALOG = Path(__file__).with_name("metrics.v1.yaml")
FIELDS = frozenset("""name description question model formula numerator denominator grain unit precision
    dimensions filters aggregation temporal_additivity null_policy zero_denominator comparability status
    blocked_reasons conditions evidence consumers""".split())


def publication_metrics(path: Path = CATALOG, *, approvals: Collection[tuple[str, str]] = ()):
    """Retorna somente as métricas aprovadas, agrupadas pelo modelo dbt.

    Cada aprovação é específica para uma métrica e uma condição. O build padrão
    não fornece aprovações condicionais.
    """
    document = json.loads(path.read_text(encoding="utf-8-sig"))
    if document["version"] != 1 or not document["metrics"]:
        raise ValueError("Versão ou catálogo inválido")
    allowed = {}
    for identifier, metric in document["metrics"].items():
        if FIELDS != metric.keys() or not metric["evidence"]:
            raise ValueError(f"Contrato incompleto para {identifier}")
        status = metric["status"]
        conditions = metric["conditions"]
        if status not in {"eligible", "conditional", "blocked"}:
            raise ValueError(f"Status desconhecido para {identifier}")
        if ((status == "conditional") != bool(conditions)
            or (status != "eligible") != bool(metric["blocked_reasons"])):
            raise ValueError(f"Regras de elegibilidade incompatíveis para {identifier}")
        if status == "eligible" or (status == "conditional" and all(
            (identifier, condition) in approvals for condition in conditions
        )):
            allowed.setdefault(metric["model"], []).append(identifier)
    return allowed
