"""Execução exclusiva do dbt contra um recorte Silver aprovado."""

import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import subprocess
import sys
from time import perf_counter

from src.analytics.metrics import publication_metrics
from src.analytics.silver_manifest import REFERENCES, resolve

PROJECT = Path(__file__).resolve().parents[2] / "analytics/dbt"


@contextmanager
def exclusive(database: Path):
    lock = database.with_suffix(".lock")
    try:
        descriptor = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError as exc:
        raise RuntimeError(f"Execução já reservada: {lock}") from exc
    try:
        with os.fdopen(descriptor, "w") as stream:
            stream.write(str(os.getpid()))
        yield
    finally:
        lock.unlink()


def run(data: Path, warehouse: Path, snapshot: str, target: str, *, on_validated=None, artifacts: Path | None = None,
        selection=None) -> None:
    import duckdb
    import pyarrow as pa

    started = perf_counter()
    output = warehouse.resolve() / snapshot
    output.mkdir(parents=True, exist_ok=True)
    database = output / "credit.duckdb"
    with exclusive(database):
        reference, partitions = resolve(data, snapshot, selection=selection)
        tables = []
        for part in partitions:
            table = part.table
            for name, value in (("silver_path", part.relative), ("silver_sha256", part.sha256),
                                ("bronze_sha256", part.bronze_sha256), ("input_sha256", reference.silver)):
                table = table.append_column(name, pa.repeat(pa.scalar(value), part.rows))
            tables.append(table)
        with duckdb.connect(str(database)) as connection:
            connection.execute("begin")
            connection.execute("create schema if not exists silver")
            connection.register("validated_silver", pa.concat_tables(tables))
            existing = connection.execute(
                "select table_type from information_schema.tables where table_schema='silver' and table_name='scr_credit'"
            ).fetchone()
            if existing == ("VIEW",):
                connection.execute("drop view silver.scr_credit")
            connection.execute("create or replace table silver.scr_credit as select * from validated_silver")
            connection.execute("create or replace table silver.expected(month integer, rows bigint, alerts bigint)")
            connection.executemany("insert into silver.expected values (?, ?, ?)",
                                   [(p.month, p.rows, p.alerts) for p in partitions])
            connection.execute("commit")
        environment = {
            **os.environ, "SCR_DUCKDB_PATH": str(database), "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
            "DBT_LOG_PATH": str(output / "logs"), "DBT_TARGET_PATH": str(artifacts or output / "target"),
        }
        command = [sys.executable, "-c", "from dbt.cli.main import cli; cli()"]
        variables = {"publication_metrics": publication_metrics(), "analytical_snapshot": snapshot,
                     "input_sha256": reference.silver}
        common = ["--project-dir", str(PROJECT), "--profiles-dir", str(PROJECT), "--target", target,
                  "--vars", json.dumps(variables)]
        commands = (["build"],) if on_validated is not None else (["build"], ["docs", "generate"])
        for args in commands:
            start = perf_counter()
            subprocess.run([*command, *args, *common], env=environment, check=True)
            print(json.dumps({"command": args, "seconds": round(perf_counter() - start, 2)}), flush=True)
        with duckdb.connect(str(database), read_only=True) as connection:
            counts = {name: connection.execute(f"select count(*) from analytics.{name}").fetchone()[0]
                      for name in ("stg_scr_credit", "int_credit_enriched", "int_credit_quality",
                                   "dim_date", "dim_geography", "dim_client", "dim_modality",
                                   "dim_risk", "fct_credit_monthly", "mart_data_quality_monthly", "mart_data_coverage")}
        if on_validated is not None:
            on_validated(database, reference, partitions, variables)
        print(json.dumps({"snapshot": snapshot, "manifest": reference.silver, "counts": counts,
                          "database_bytes": database.stat().st_size, "seconds": round(perf_counter() - started, 2)}))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=Path("data"))
    parser.add_argument("--warehouse", type=Path, default=Path("data/warehouse"))
    parser.add_argument("--snapshot", choices=REFERENCES, required=True)
    parser.add_argument("--target", choices=("local", "docker"), default="local")
    args = parser.parse_args()
    run(args.data, args.warehouse, args.snapshot, args.target)


if __name__ == "__main__":
    main()
