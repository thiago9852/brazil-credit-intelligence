"""Compara as chaves dimensionais dos recortes oficiais já construídos."""

import argparse
import json
from pathlib import Path

from src.analytics.silver_manifest import REFERENCES

DIMENSIONS = {
    "date": "data_base",
    "geography": "estado, sub_regiao",
    "client": "cliente",
    "modality": "modalidade",
    "risk": "regime_risco, risco",
}


def verify(warehouse: Path) -> dict[str, int]:
    import duckdb

    with duckdb.connect() as connection:
        for snapshot, reference in REFERENCES.items():
            path = str((warehouse / snapshot / "credit.duckdb").resolve(strict=True))
            literal = "'" + path.replace("'", "''") + "'"
            connection.execute(f"attach {literal} as {snapshot} (read_only)")
            inputs = connection.execute(
                f"select input_sha256, count(*) from {snapshot}.analytics.fct_credit_monthly group by 1"
            ).fetchall()
            if inputs != [(reference.silver, reference.rows)]:
                raise ValueError(f"Fato incompatível com o manifesto {snapshot}")
        counts = {}
        for dimension, natural in DIMENSIONS.items():
            query = f"select {natural}, {dimension}_key from {{}}.analytics.dim_{dimension}"
            left, right = (query.format(snapshot) for snapshot in ("historical", "incremental"))
            if connection.execute(f"select count(*) from ({left} except all {right})").fetchone()[0]:
                raise ValueError(f"Chave natural ou substituta mudou em dim_{dimension}")
            counts[f"dim_{dimension}"] = connection.execute(f"select count(*) from ({left})").fetchone()[0]
        projection = "credit_key, date_key, geography_key, client_key, modality_key, risk_key"
        left = f"select {projection} from historical.analytics.fct_credit_monthly"
        right = f"""select {projection} from incremental.analytics.fct_credit_monthly
            join incremental.analytics.dim_date using (date_key)
            where data_base <= {REFERENCES['historical'].end}"""
        delta = f"({left} except all {right}) union all ({right} except all {left})"
        if connection.execute(f"select count(*) from ({delta})").fetchone()[0]:
            raise ValueError("Chaves do fato mudaram nas competências compartilhadas")
        counts["fct_credit_monthly"] = REFERENCES["historical"].rows
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--warehouse", type=Path, default=Path("data/warehouse"))
    args = parser.parse_args()
    print(json.dumps(verify(args.warehouse)))


if __name__ == "__main__":
    main()
