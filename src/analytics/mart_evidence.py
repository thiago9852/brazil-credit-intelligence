"""Extrai evidências dos marts a partir dos bancos e dos artefatos dbt."""

import argparse
import hashlib
import json
from pathlib import Path
import re


def report(database_dir: Path, data_dir: Path, build_log: Path) -> dict:
    import duckdb

    log = re.sub(r"\x1b\[[0-9;]*m", "", build_log.read_text(encoding="utf-8-sig"))
    runs = [json.loads(line) for line in log.splitlines() if line.startswith("{")]
    timings = dict(re.findall(
        r"(?:OK created sql (?:table|view) model analytics\.|PASS )([\w]+)\s+\.+ \[(?:OK|PASS) in ([\d.]+)s\]", log
    ))
    with duckdb.connect(str(database_dir / "credit.duckdb"), read_only=True) as connection:
        totals = connection.execute(
            """select sum(registros), sum(alertas), count(*) from analytics.mart_data_quality_monthly"""
        ).fetchone()
        coverage = connection.execute(
            """select disponibilidade, count(*) from analytics.mart_data_coverage group by all order by 1"""
        ).fetchall()
        october = connection.execute(
            """select registros, alertas, taxa_alertas, residuo_liquido, soma_residuos_absolutos
               from analytics.mart_data_quality_monthly where competencia = date '2026-10-01'"""
        ).fetchone()
        categories = connection.execute(
            """select d.competencia, m.modalidade, f.geografia_nao_identificada,
                      count(*) as registros, countif(f.residuo_acima_0_04) as alertas,
                      sum(f.residuo) as liquido, sum(f.residuo_absoluto) as soma_absoluta,
                      max(f.residuo_absoluto) as max_absoluto
               from analytics.fct_credit_monthly f
               join analytics.dim_date d using (date_key)
               join analytics.dim_modality m using (modality_key)
               group by all order by 1, 2, 3"""
        ).fetchall()
    hashes = {path.name: hashlib.sha256(path.read_bytes()).hexdigest()
              for path in (data_dir / "silver/manifests").iterdir() if path.suffix == ".json"}
    return {"runs": runs, "model_and_test_seconds": timings, "totals": totals,
            "coverage": coverage, "october": october, "category_diagnostics": categories,
            "silver_manifest_hashes": hashes}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database_dir", type=Path)
    parser.add_argument("build_log", type=Path)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    args = parser.parse_args()
    print(json.dumps(report(args.database_dir, args.data_dir, args.build_log), default=str, ensure_ascii=False))


if __name__ == "__main__":
    main()
