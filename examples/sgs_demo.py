"""Demonstração local da transformação SGS com uma observação sintética."""

import argparse
from collections import Counter
from datetime import date
from decimal import Decimal
import json
from pathlib import Path
from unittest.mock import patch

import duckdb

from src.analytics import sgs_build
from src.ingestion import sgs
from src.orchestration.selection import select_fixture
from src.transformation import sgs as sgs_silver


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path, help="Diretório de saída novo ou vazio")
    output = parser.parse_args().output.resolve()
    if output.is_relative_to(Path(__file__).resolve().parents[1]):
        parser.error("Escolha uma saída fora da árvore do projeto.")
    try:
        output.mkdir(parents=True, exist_ok=True)
        if any(output.iterdir()):
            parser.error("Use um diretório vazio para a demonstração.")
    except OSError as error:
        parser.error(f"Não foi possível preparar o diretório de saída ({error.strerror}).")
    root = output / "fixtures" / "sgs"
    # Mesma resposta sintética do teste de autorização de fixture SGS.
    with patch("src.ingestion.sgs.request_month", return_value=b'[{"data":"01/01/2026","valor":"1.20"}]'):
        bronze = sgs.collect(root, date(2026, 10, 31), [20539], start_year=2026)
    silver = sgs_silver.transform(root, bronze)
    selection = select_fixture("sgs", root, bronze, silver)

    def verify_gold(database: Path) -> None:
        with duckdb.connect(str(database), read_only=True) as connection:
            rows = connection.execute("""
                select series_code, competence, value, point_in_time_eligible,
                       bronze_manifest_sha256, silver_manifest_sha256
                from analytics.fct_sgs_monthly
            """).fetchall()
        expected = [(20539, date(2026, 1, 1), Decimal("1.20"), False,
                     selection.bronze_hash, selection.silver_hash)]
        if rows != expected:
            raise RuntimeError("Observação ou linhagem Gold divergente.")

    gold = output / "gold"
    report = sgs_build.run(root, gold, "local", selection=selection, on_validated=verify_gold)
    results = json.loads((gold / "target" / "run_results.json").read_text(encoding="utf-8"))["results"]
    statuses = Counter((r["unique_id"].split(".", 1)[0], r["status"]) for r in results)
    if statuses != {("model", "success"): 12, ("test", "pass"): 33}:
        raise RuntimeError(f"Resultado dbt inesperado: {statuses}")

    summary = {
        "dataset": "synthetic",
        "built_models": statuses["model", "success"],
        "passed_tests": statuses["test", "pass"],
        "observations": report["counts"]["fct_sgs_monthly"],
        "point_in_time_eligible": False,
        "bronze_manifest_sha256": selection.bronze_hash,
        "silver_manifest_sha256": selection.silver_hash,
    }
    (output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(summary))


if __name__ == "__main__":
    main()

