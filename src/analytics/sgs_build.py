"""Build dbt local contra o snapshot SGS oficial verificado."""

import argparse
from datetime import date
import json
import os
from pathlib import Path
import subprocess
import sys
from time import perf_counter

import pyarrow as pa
import pyarrow.parquet as pq

from src.analytics.build import exclusive
from src.ingestion.sgs import SERIES, digest, load_manifest, read_chunk
from src.storage.local import file_sha256
from src.transformation.sgs import SCHEMA, row

SILVER = "3650a578ec53b352b5ef75d101a2dc7a3698ea8c07798955c10379a1453207fe"
BRONZE = "fd710b309919b4638815a2382a9a4b49653eda654ea7d51f660f26db2a281d83"
ANALYTICS = Path(__file__).resolve().parents[2] / "analytics"
PROJECT = ANALYTICS / "dbt_sgs"
MODELS = ("stg_sgs_observations", "int_sgs_enriched", "int_sgs_quality",
          "dim_sgs_series", "dim_sgs_date", "fct_sgs_monthly",
          "mart_sgs_credit_stock", "mart_sgs_credit_conditions", "mart_sgs_economic_context", "mart_sgs_reconciliation", "mart_sgs_data_quality", "mart_sgs_forecast_dataset")


def within(root: Path, relative: str) -> Path:
    path = root / relative
    if path.resolve(strict=True) != path:
        raise ValueError(f"Caminho SGS redirecionado: {relative}")
    return path


def verified_source(root: Path, *, selection=None, authorizing: bool = False) -> pa.Table:
    root = root.resolve(strict=True)
    if selection is not None:
        # Durante a autorização, o token ainda não existe; hashes e caminhos são conferidos.
        selection.verify(root, "sgs", token=not authorizing)
    silver_id, bronze_id = (SILVER, BRONZE) if selection is None else (selection.silver_hash, selection.bronze_hash)
    silver_path = within(root, f"silver/manifests/{silver_id}.json")
    payload = silver_path.read_bytes()
    if digest(payload) != silver_id:
        raise ValueError("SHA-256 do manifesto Silver SGS divergente")
    silver = json.loads(payload)
    if (silver["source"], silver["layer"], silver["version"], silver["bronze_manifest_sha256"]) != (
        "sgs", "silver", 1, bronze_id
    ):
        raise ValueError("Contrato Silver SGS inválido")
    bronze = load_manifest(within(root, f"bronze/manifests/{bronze_id}.json"))
    grouped = {code: {} for code in bronze["codes"]}
    if (not grouped or not grouped.keys() <= SERIES.keys() or set(silver["series"]) != set(map(str, grouped))
        or (selection is None and grouped.keys() != SERIES.keys())):
        raise ValueError("Cobertura de séries inválida")
    for entry in bronze["chunks"]:
        group = grouped[entry["code"]]
        for month, value in read_chunk(root, entry).items():
            if month in group:
                raise ValueError("Competência Bronze duplicada")
            group[month] = row(entry["code"], month, value, entry)
    tables = []
    for code, group in grouped.items():
        entry = silver["series"][str(code)]
        relative = f"silver/v1/{bronze_id}/{code}.parquet"
        if entry["path"] != relative:
            raise ValueError("Caminho Parquet SGS inválido")
        path = within(root, relative)
        body = path.read_bytes()
        if (len(body), digest(body)) != (entry["bytes"], entry["sha256"]):
            raise ValueError(f"SHA-256 ou tamanho Silver SGS divergente: {code}")
        with pq.ParquetFile(pa.BufferReader(body), page_checksum_verification=True) as parquet:
            table = parquet.read()
        table.validate(full=True)
        months = sorted(group)
        expected = pa.Table.from_pylist([group[m] for m in months], schema=SCHEMA)
        if (not table.equals(expected, check_metadata=True) or len(months) != entry["rows"]
            or (months[0], months[-1]) != tuple(date.fromisoformat(entry[k]) for k in ("first", "last"))):
            raise ValueError(f"Silver SGS diverge do Bronze: {code}")
        for col, value in (("silver_sha256", entry["sha256"]), ("silver_manifest_sha256", silver_id),
                           ("bronze_manifest_sha256", bronze_id)):
            table = table.append_column(col, pa.repeat(pa.scalar(value), table.num_rows))
        tables.append(table)
    return pa.concat_tables(tables)


def catalog() -> pa.Table:
    data = json.loads((ANALYTICS / "sgs_metrics.v1.json").read_bytes())
    if data["version"] != 1 or data["source"] != "sgs" or set(data["series"]) != set(map(str, SERIES)):
        raise ValueError("Catálogo SGS inválido")
    rows = []
    for code, policy in data["series"].items():
        if any(policy[key] not in {"eligible", "conditional", "blocked"}
               for key in ("descriptive", "business", "target", "feature", "point_in_time")):
            raise ValueError("Status SGS inválido")
        rows.append({"series_code": int(code), **policy})
    return pa.Table.from_pylist(rows)


def run(root: Path, output: Path, target: str, *, on_validated=None, artifacts: Path | None = None,
        selection=None) -> dict:
    import duckdb

    policy = json.loads((ANALYTICS / "sgs_metrics.v2.json").read_bytes())
    products = policy["products"]
    if policy["version"] != 2 or policy["source"] != "sgs" or set(products) != set(MODELS[6:]):
        raise ValueError("Catálogo de marts SGS incompatível")
    if products["mart_sgs_forecast_dataset"]["status"] != "candidate_only":
        raise ValueError("Dataset SGS autorizado apenas como candidato retrospectivo")
    started = perf_counter()
    output = output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    database = output / "sgs.duckdb"
    with exclusive(database):
        source, metadata = verified_source(root, selection=selection), catalog()
        with duckdb.connect(str(database)) as connection:
            connection.register("selected", source)
            connection.register("policies", metadata)
            connection.execute("begin")
            connection.execute("create schema if not exists sgs_silver")
            connection.execute("create or replace table sgs_silver.observations as select * from selected")
            connection.execute("create or replace table sgs_silver.eligibility as select * from policies")
            connection.execute("commit")
        environment = {**os.environ, "SGS_DUCKDB_PATH": str(database),
                       "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
                       "DBT_TARGET_PATH": str(artifacts or output / "target"), "DBT_LOG_PATH": str(output / "logs")}
        common = ["--project-dir", str(PROJECT), "--profiles-dir", str(PROJECT), "--target", target]
        if selection is not None:
            common.extend(("--vars", json.dumps({"isolated_input": True})))
        timings = {}
        actions = (["build"],) if on_validated else (["build"], ["docs", "generate"])
        for action in actions:
            start = perf_counter()
            subprocess.run([sys.executable, "-c", "from dbt.cli.main import cli; cli()", *action, *common],
                           env=environment, check=True)
            timings[" ".join(action)] = round(perf_counter() - start, 2)
        with duckdb.connect(str(database), read_only=True) as connection:
            counts = {model: connection.execute(f"select count(*) from analytics.{model}").fetchone()[0]
                      for model in MODELS}
            schema = connection.execute("describe analytics.fct_sgs_monthly").fetchall()
            sizes = connection.execute("select series_code,count(*) from analytics.fct_sgs_monthly group by 1 order by 1").fetchall()
        if on_validated:
            on_validated(database)
        return {"counts": counts, "by_series": sizes, "schema": {x[0]: x[1] for x in schema}, "seconds": timings,
                "database_bytes": database.stat().st_size, "total_seconds": round(perf_counter() - started, 2),
                "silver_sha256": SILVER, "bronze_sha256": BRONZE,
                "catalog_sha256": file_sha256(ANALYTICS / "sgs_metrics.v2.json")}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("data/sgs"))
    parser.add_argument("--output", type=Path, default=Path("data/warehouse/sgs"))
    parser.add_argument("--target", choices=("local", "docker"), default="local")
    args = parser.parse_args()
    print(json.dumps(run(args.root, args.output, args.target)))


if __name__ == "__main__":
    main()
