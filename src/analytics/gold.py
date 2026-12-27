"""Publica localmente os dois marts Gold v1 após um build exclusivo e novo."""

import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory

from src.analytics.build import PROJECT, run
from src.analytics.metrics import CATALOG, publication_metrics
from src.analytics.silver_manifest import REFERENCES

PRODUCTS = {
    "mart_data_quality_monthly": ["reconciliation_alert_rate", "reconciliation_diagnostics"],
    "mart_data_coverage": ["coverage"],
}
QUALITY_SCHEMA = """date_key:VARCHAR competencia:DATE regime_risco:VARCHAR input_sha256:VARCHAR
silver_path:VARCHAR silver_sha256:VARCHAR bronze_sha256:VARCHAR registros:BIGINT residuos_nao_zero:HUGEINT
alertas:HUGEINT residuo_liquido:DECIMAL(38,2) soma_residuos_absolutos:DECIMAL(38,2)
max_residuo_absoluto:DECIMAL(38,2) residuos_zero:HUGEINT residuos_ate_0_04:HUGEINT
geografia_nao_identificada:HUGEINT modalidade_nao_identificada:HUGEINT risco_nulo:HUGEINT risco_nd:HUGEINT
taxa_alertas:DECIMAL(38,8) disponibilidade:VARCHAR publication_status:VARCHAR"""
COVERAGE_SCHEMA = """competencia:DATE date_key:VARCHAR registros:BIGINT silver_path:VARCHAR
silver_sha256:VARCHAR bronze_sha256:VARCHAR input_sha256:VARCHAR regime_risco:VARCHAR disponibilidade:VARCHAR
meses_disponiveis_no_ano:BIGINT ano_completo:BOOLEAN publication_status:VARCHAR"""
SCHEMAS = dict(zip(PRODUCTS, (QUALITY_SCHEMA, COVERAGE_SCHEMA), strict=True))


def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def canonical(value: dict) -> bytes:
    return json.dumps(value, sort_keys=True, ensure_ascii=False, indent=2).encode("utf-8") + b"\n"


def identity(snapshot: str, selection=None) -> dict:
    import duckdb
    import pyarrow
    from importlib.metadata import version

    sources = sorted(
        p for p in PROJECT.rglob("*")
        if p.is_file() and p.suffix in {".sql", ".yml", ".yaml"}
        and p.relative_to(PROJECT).parts[0] not in {"target", "logs", "dbt_packages"}
    )
    return {
        "contract": "gold-v1", "exporter": "1.0.0", "snapshot": snapshot,
        "silver_manifest_sha256": REFERENCES[snapshot].silver if selection is None else selection.silver_hash,
        **({"local_input": selection.document()} if selection is not None else {}),
        "metrics_catalog_version": 1, "metrics_catalog_sha256": sha(CATALOG),
        "dbt_fingerprint": hashlib.sha256(canonical({
            p.relative_to(PROJECT).as_posix(): sha(p) for p in sources
        })).hexdigest(),
        "python_code": {p.name: sha(p) for p in (
            Path(__file__), Path(__file__).with_name("build.py"),
            Path(__file__).with_name("metrics.py"), Path(__file__).with_name("silver_manifest.py"),
        )},
        "runtime": {"duckdb": duckdb.__version__, "pyarrow": pyarrow.__version__,
                    "dbt": version("dbt-core"), "adapter": version("dbt-duckdb")},
        "encoding": {"compression": "zstd", "level": 3, "page_checksums": True,
                     "order": "competencia", "hugeint": "decimal128(38,0)"},
    }


def validate_dbt(target: Path, variables: dict) -> dict:
    results = json.loads((target / "run_results.json").read_bytes())
    manifest = json.loads((target / "manifest.json").read_bytes())
    nodes = manifest["nodes"]
    enabled = {uid for uid, node in nodes.items() if node["resource_type"] in {"model", "test"}}
    rows = results["results"]
    invocation = results["metadata"]["invocation_id"]
    if (manifest["metadata"]["invocation_id"] != invocation
        or results["args"].get("vars") != variables or len(rows) != len(enabled)
        or {row["unique_id"] for row in rows} != enabled
        or sum(nodes[uid]["resource_type"] == "test" for uid in enabled) < 77
        or any(row["status"] != ("pass" if nodes[row["unique_id"]]["resource_type"] == "test"
                                 else "success") for row in rows)):
        raise ValueError("Artefatos dbt incompletos, divergentes ou com falhas")
    tagged = {node["name"] for node in nodes.values()
              if node["resource_type"] == "model" and "publication_candidate" in node["tags"]}
    if tagged != PRODUCTS.keys():
        raise ValueError("Modelos candidatos divergentes")
    return {"invocation_id": invocation, "models": sum(row["status"] == "success" for row in rows),
            "tests": sum(row["status"] == "pass" for row in rows),
            "run_results_sha256": sha(target / "run_results.json"), "manifest_sha256": sha(target / "manifest.json")}


def export(data: Path, warehouse: Path, gold: Path, snapshot: str, target: str = "local", *, selection=None) -> Path:
    import duckdb
    import pyarrow as pa
    import pyarrow.parquet as pq

    if publication_metrics() != PRODUCTS:
        raise ValueError("Catálogo não corresponde à lista Gold v1")
    version = identity(snapshot, selection)
    snapshot_id = hashlib.sha256(canonical(version)).hexdigest()
    parent = gold.resolve() / "scr" / "v1" / snapshot
    parent.mkdir(parents=True, exist_ok=True)
    destination = parent / snapshot_id

    with TemporaryDirectory(prefix=".stage-", dir=parent) as temporary:
        staging = Path(temporary)
        release = staging / "release"
        release.mkdir()
        artifacts = staging / "dbt"

        def publish(database, reference, partitions, variables):
            if identity(snapshot, selection) != version or publication_metrics() != PRODUCTS:
                raise ValueError("Código ou catálogo mudou durante a execução")
            tests = validate_dbt(artifacts, variables)
            lineage = {p.month: (p.relative, p.sha256, p.bronze_sha256, p.rows) for p in partitions}
            coverage_months = 83
            if snapshot == "public_local":
                first, last = min(lineage), max(lineage)
                coverage_months = 12 * (last // 100 - first // 100) + last % 100 - first % 100 + 1
            outputs = {}
            with duckdb.connect(str(database), read_only=True) as connection:
                source = connection.execute(
                    "select input_sha256, count(*) from analytics.fct_credit_monthly group by 1"
                ).fetchall()
                if source != [(reference.silver, reference.rows)]:
                    raise ValueError("Banco não corresponde ao recorte Silver")
                for model in PRODUCTS:
                    schema = [tuple(col.split(":")) for col in SCHEMAS[model].split()]
                    actual = connection.execute(f"describe analytics.{model}").fetchall()
                    if [(row[0], row[1]) for row in actual] != schema:
                        raise ValueError(f"Esquema SQL incompatível: {model}")
                    projection = ", ".join(
                        f"cast({name} as decimal(38,0)) as {name}" if kind == "HUGEINT" else name
                        for name, kind in schema
                    )
                    table = connection.execute(
                        f"select {projection} from analytics.{model} order by competencia"
                    ).to_arrow_table()
                    expected = len(partitions) if model == "mart_data_quality_monthly" else coverage_months
                    if table.num_rows != expected:
                        raise ValueError(f"Contagem incompatível: {model}")
                    seen = set()
                    for row in table.to_pylist():
                        month = row["competencia"].year * 100 + row["competencia"].month
                        part = (row["silver_path"], row["silver_sha256"], row["bronze_sha256"], row["registros"])
                        if (month in seen or row["input_sha256"] != reference.silver
                            or row["publication_status"] != "eligible"
                            or part != lineage.get(month, (None, None, None, None))
                            or (row["disponibilidade"] == "available") != (month in lineage)):
                            raise ValueError(f"Linhagem ou elegibilidade inválida: {model} {month}")
                        seen.add(month)
                    if not lineage.keys() <= seen:
                        raise ValueError(f"Cobertura incompleta: {model}")
                    for name, kind in schema:
                        if kind.startswith("DECIMAL") or kind == "HUGEINT":
                            precision, scale = (38, 0) if kind == "HUGEINT" else map(int, kind[8:-1].split(","))
                            if table.schema.field(name).type != pa.decimal128(precision, scale):
                                raise ValueError(f"Precisão incompatível: {name}")
                    path = release / f"{model}.parquet"
                    pq.write_table(table, path, compression="zstd", compression_level=3, write_page_checksum=True)
                    with pq.ParquetFile(path, page_checksum_verification=True) as parquet:
                        restored = parquet.read()
                    restored.validate(full=True)
                    if not restored.equals(table, check_metadata=True):
                        raise ValueError(f"Parquet divergente: {model}")
                    outputs[model] = {"file": path.name, "sha256": sha(path), "bytes": path.stat().st_size,
                                      "rows": expected, "sql_schema": [list(col) for col in schema],
                                      "parquet_schema": {f.name: str(f.type) for f in restored.schema}}
            if destination.exists():
                old = json.loads((destination / "manifest.json").read_bytes())
                if (old["snapshot_id"] != snapshot_id or old["identity"] != version or old["products"] != outputs
                    or any(sha(destination / item["file"]) != item["sha256"] for item in outputs.values())
                    or any(sha(destination / "evidence" / name) != old["dbt"][key] for name, key in (
                        ("run_results.json", "run_results_sha256"), ("manifest.json", "manifest_sha256")
                    ))):
                    raise ValueError("Snapshot existente com divergência; preservado")
                return
            evidence = release / "evidence"
            evidence.mkdir()
            for name in ("manifest.json", "run_results.json"):
                shutil.copyfile(artifacts / name, evidence / name)
            (release / "manifest.json").write_bytes(canonical({
                "snapshot_id": snapshot_id, "identity": version, "products": outputs, "dbt": tests,
                "created_at": datetime.now(timezone.utc).isoformat(),
            }))
            release.rename(destination)

        run(data, warehouse, snapshot, target, on_validated=publish, artifacts=artifacts,
            **({"selection": selection} if selection is not None else {}))
    return destination


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", choices=REFERENCES, required=True)
    parser.add_argument("--data", type=Path, default=Path("data"))
    parser.add_argument("--warehouse", type=Path, default=Path("data/warehouse"))
    parser.add_argument("--gold", type=Path, default=Path("data/gold"))
    parser.add_argument("--target", choices=("local", "docker"), default="local")
    args = parser.parse_args()
    print(export(args.data, args.warehouse, args.gold, args.snapshot, args.target))


if __name__ == "__main__":
    main()
