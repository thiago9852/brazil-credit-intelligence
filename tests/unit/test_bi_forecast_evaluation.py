from decimal import Decimal, localcontext
import json
from pathlib import Path

import pytest

from src.orchestration.model_lifecycle import digest

ROOT = Path(__file__).resolve().parents[2]
FINAL = ROOT / "data/forecasting/v1/final/129fa600eaa74d338a7393e6223d4746e89702f7a276a3c3417a2b8c0ce50ea7"
BI = ROOT / "data/bi/service/v1/34f9e8735b327c08945e56256482ac054625254bedb5161fef996f04658692da"


def test_query_preserves_original_and_uses_explicit_culture():
    query = (ROOT / "bi/power_query/avaliacao_final.m").read_text(encoding="utf8")
    assert '{"escala_mase", "escala_mase_original"}' in query
    assert '"en-US"' in query and "Number.FromText(" in query
    assert "if [escala_mase_original] = null" in query
    assert "if Escala <= 0" in query
    assert '{"h", Int64.Type}' in query


def test_official_forecast_evaluation():
    pq = pytest.importorskip("pyarrow.parquet")
    path = FINAL / "previsoes.parquet"
    if not path.is_file() or not (BI / "avaliacao_final.parquet").is_file():
        pytest.skip("Artefatos oficiais locais indisponíveis")
    assert digest(path) == digest(BI / "avaliacao_final.parquet") == (
        "71d6a81406dfaeba0c3aa4251dd568896f922a18de563e829ba1369c2f5d4ee3"
    )
    table = pq.read_table(path)
    assert str(table.schema.field("escala_mase").type) == "string"
    assert str(table.schema.field("erro_quadrático").type) == "decimal256(76, 24)"
    rows = table.to_pylist()
    assert len(rows) == len({(r["modelo"], r["origem"], r["h"]) for r in rows}) == 99
    official = json.loads((FINAL / "metricas.json").read_bytes())
    with localcontext() as context:
        context.prec = 76
        for row in rows:
            assert row["erro"] == row["observado"] - row["previsto"]
            assert row["erro_quadrático"] == row["erro"] ** 2
            assert Decimal(row["escala_mase"]) > 0
        for item in official:
            selected = [r for r in rows if r["modelo"] == item["modelo"] and
                        (item["h"] == "todos" or r["h"] == item["h"])]
            n = len(selected)
            assert n == item["n"]
            assert (sum(r["erro_quadrático"] for r in selected) / n).sqrt() == Decimal(item["rmse"])
            assert sum(r["erro"] for r in selected) / n == Decimal(item["viés"])
            assert sum(r["erro_absoluto"] / Decimal(r["escala_mase"]) for r in selected) / n == Decimal(item["mase"])
