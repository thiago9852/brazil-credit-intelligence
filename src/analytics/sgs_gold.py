"""Exportação local e imutável da Gold SGS."""

import argparse
import hashlib
from importlib.metadata import version
import json
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from src.analytics.gold import canonical, sha
from src.analytics.sanitize import clean, review
from src.analytics.sgs_build import ANALYTICS, BRONZE, MODELS, PROJECT, SILVER, run

COUNTS = dict(zip(MODELS[6:], (1405, 376, 768, 236, 9, 236), strict=True))
FORECAST = "mart_sgs_forecast_dataset"
POLICY = {
    "series_code": 20539, "months": 236, "start": "2007-03", "end": "2026-10",
    "unit": "R$ milhões", "revised_data": True, "uniform_comparability_proven": False,
    "complete_historical_vintages": False, "usage": "retrospective_univariate_revised_only",
    "point_in_time": "blocked", "prospective": "blocked", "multivariate": "conditional",
}
STATUSES = dict(zip(COUNTS, ("eligible_descriptive", "eligible", "eligible_descriptive",
                            "diagnostic", "eligible", "candidate_only"), strict=True))
CONTRACT = ANALYTICS / "sgs_gold_contract.v1.json"
CATALOG = ANALYTICS / "sgs_metrics.v2.json"
if not CATALOG.is_file():
    CATALOG = Path(__file__).with_name("sgs_metrics.v2.json")


def fingerprint(selection=None) -> dict:
    tracked = [CONTRACT, CATALOG, ANALYTICS / "sgs_metrics.v1.json",
               ANALYTICS.parent / "requirements-analytics.lock"]
    tracked.extend(p for p in PROJECT.rglob("*") if p.is_file()
                   and p.relative_to(PROJECT).parts[0] in {"models", "tests", "macros"})
    tracked.extend((PROJECT / "dbt_project.yml", PROJECT / "profiles.yml"))
    tracked.extend(Path(__file__).with_name(name) for name in ("sgs_gold.py", "sgs_build.py", "gold.py", "sanitize.py"))
    return {"contract": "sgs-gold-v1", "silver": SILVER if selection is None else selection.silver_hash,
            "bronze": BRONZE if selection is None else selection.bronze_hash,
            **({"local_input": selection.document()} if selection is not None else {}),
            "encoding": {"compression": "zstd", "level": 3, "page_checksums": True, "hugeint": "decimal(38,0)"},
            "files": {p.relative_to(ANALYTICS.parent).as_posix(): sha(p) for p in tracked},
            "versions": {name: version(name) for name in ("duckdb", "pyarrow", "dbt-core", "dbt-duckdb")}}


def check_catalog() -> None:
    catalog = json.loads(CATALOG.read_bytes())
    if (catalog["source"], catalog["version"], {k: v["status"] for k, v in catalog["products"].items()}) != (
        "sgs", 2, STATUSES
    ):
        raise ValueError("Política de elegibilidade Gold SGS incompatível")


def evidence(target: Path) -> dict[str, bytes]:
    docs = {name: json.loads((target / name).read_bytes()) for name in ("manifest.json", "run_results.json")}
    manifest, results = docs.values()
    nodes = {k: v for k, v in manifest["nodes"].items() if v["resource_type"] in ("model", "test")}
    outcomes = results["results"]
    if (manifest["metadata"]["invocation_id"] != results["metadata"]["invocation_id"]
        or {v["name"] for v in nodes.values() if v["resource_type"] == "model"} != set(MODELS)
        or len(nodes) != 45 or len(outcomes) != 45 or {v["unique_id"] for v in outcomes} != nodes.keys()
        or any(v["status"] != ("pass" if nodes[v["unique_id"]]["resource_type"] == "test" else "success")
               for v in outcomes)):
        raise ValueError("Artefatos dbt incompatíveis com o build SGS")
    results["args"] = {k: results["args"][k] for k in ("target", "which") if k in results["args"]}
    for item in docs.values():
        item["metadata"].pop("env", None)
    sanitized = {name: canonical(clean(item)) for name, item in docs.items()}
    for payload in sanitized.values():
        review(payload)
    return sanitized


def checked_forecast(rows: list[dict]) -> None:
    dates = [(r["competence"].year, r["competence"].month) for r in rows]
    expected = [(i // 12, i % 12 + 1) for i in range(2007 * 12 + 2, 2026 * 12 + 10)]
    if dates != expected or any(r["unit"] != POLICY["unit"] or r["value"] is None
        or r["available_at"] is not None or r["point_in_time_eligible"] or r["prospective_eligible"]
        or r["usage"] != POLICY["usage"] for r in rows):
        raise ValueError("Dataset de pesquisa diverge das restrições autorizadas")


def publish_release(release: Path, destination: Path, stable: dict) -> None:
    if destination.exists():
        saved = json.loads((destination / "manifest.json").read_bytes())
        if saved["stable"] != stable or any(sha(destination / name) != checksum
                                             for name, checksum in saved["files"].items()):
            raise ValueError("Conteúdo divergente em snapshot Gold SGS existente")
        return
    release.rename(destination)


def export(root: Path, warehouse: Path, output: Path, target: str, *, selection=None) -> Path:
    import duckdb

    check_catalog()
    identity = fingerprint(selection)
    if selection is None:
        counts = COUNTS
        fact_rows = 2549
    else:
        from src.analytics.sgs_build import verified_source

        source = verified_source(root, selection=selection)
        counts = {"mart_sgs_data_quality": len(set(source["series_code"].to_pylist()))}
        fact_rows = source.num_rows
    snapshot = hashlib.sha256(canonical(identity)).hexdigest()
    parent = output.resolve() / "v1"
    parent.mkdir(parents=True, exist_ok=True)
    destination = parent / snapshot
    with TemporaryDirectory(prefix=".stage-", dir=parent) as scratch:
        scratch = Path(scratch)
        release = scratch / "release"
        release.mkdir()
        artifacts = scratch / "dbt"

        def commit(database: Path) -> None:
            check_catalog()
            if fingerprint(selection) != identity:
                raise ValueError("Código ou contrato SGS mudou durante o build")
            sanitized = evidence(artifacts)
            schemas = json.loads(CONTRACT.read_bytes())
            products = {}
            with duckdb.connect(str(database), read_only=True) as db:
                if db.execute("""select silver_manifest_sha256, bronze_manifest_sha256, count(*)
                              from analytics.fct_sgs_monthly group by all""").fetchall() != [
                                  (identity["silver"], identity["bronze"], fact_rows)]:
                    raise ValueError("Identidade do banco SGS incompatível")
                for model, expected in counts.items():
                    schema = [(r[0], r[1]) for r in db.execute(f"describe analytics.{model}").fetchall()]
                    if [list(r) for r in schema] != schemas[model]:
                        raise ValueError(f"Esquema Gold SGS incompatível: {model}")
                    projection = ", ".join(f"cast({col} as decimal(38,0)) as {col}" if kind == "HUGEINT"
                                           else col for col, kind in schema)
                    key = ("series_code, competence" if model in list(COUNTS)[:3] else
                           "series_code" if model == "mart_sgs_data_quality" else "competence")
                    table = db.execute(f"select {projection} from analytics.{model} order by {key}").to_arrow_table()
                    schema_utc = pa.schema([
                        field.with_type(pa.timestamp(field.type.unit, tz="UTC"))
                        if pa.types.is_timestamp(field.type) and field.type.tz else field
                        for field in table.schema
                    ])
                    table = table.cast(schema_utc)
                    rows = table.to_pylist()
                    keys = [tuple(r[k] for k in key.split(", ")) for r in rows]
                    if len(rows) != expected or len(set(keys)) != expected or any(None in k for k in keys):
                        raise ValueError(f"Grão ou contagem Gold SGS incompatível: {model}")
                    if any(r["silver_manifest_sha256"] != identity["silver"] for r in rows):
                        raise ValueError(f"Linhagem incompleta: {model}")
                    name = f"{model}.parquet"
                    folder = release
                    if model == FORECAST:
                        checked_forecast(rows)
                        table = table.replace_schema_metadata({b"sgs_usage_policy": canonical(POLICY)})
                        folder = release / "research"
                        folder.mkdir()
                    path = folder / name
                    pq.write_table(table, path, compression="zstd", compression_level=3, write_page_checksum=True)
                    with pq.ParquetFile(path, page_checksum_verification=True) as parquet:
                        restored = parquet.read()
                    restored.validate(full=True)
                    if not restored.equals(table, check_metadata=True):
                        raise ValueError(f"Parquet Gold SGS divergente: {model}")
                    db.register("gold_roundtrip", restored)
                    left = f"select {projection} from analytics.{model}"
                    right = "select * from gold_roundtrip"
                    if db.execute(f"select count(*) from (({left} except all {right}) union all "
                                  f"({right} except all {left}))").fetchone()[0]:
                        raise ValueError(f"Equivalência SQL Gold SGS divergente: {model}")
                    products[model] = {"path": path.relative_to(release).as_posix(), "rows": expected,
                                       "bytes": path.stat().st_size, "sha256": sha(path), "schema": schemas[model],
                                       "parquet_types": {field.name: str(field.type) for field in restored.schema},
                                       "status": STATUSES[model]}
            for folder in ("evidence/original", "evidence/sanitized"):
                (release / folder).mkdir(parents=True)
            for name, payload in sanitized.items():
                shutil.copyfile(artifacts / name, release / "evidence/original" / name)
                (release / "evidence/sanitized" / name).write_bytes(payload)
            stable = {"snapshot_id": snapshot, "identity": identity, "products": products,
                      "research_policy": POLICY}
            files = {p.relative_to(release).as_posix(): sha(p) for p in release.rglob("*") if p.is_file()}
            invocation = json.loads(sanitized["run_results.json"])["metadata"]["invocation_id"]
            publication = {"source_snapshot": snapshot, "dbt_invocation": invocation,
                           "files": {k: v for k, v in files.items() if "/original/" not in k},
                           "original_evidence": {k: v for k, v in files.items() if "/original/" in k},
                           "stable": stable}
            publication["id"] = hashlib.sha256(canonical(publication)).hexdigest()
            (release / "publication-manifest.json").write_bytes(canonical(publication))
            files["publication-manifest.json"] = sha(release / "publication-manifest.json")
            (release / "manifest.json").write_bytes(canonical({"stable": stable, "files": files}))
            publish_release(release, destination, stable)

        run(root, warehouse, target, on_validated=commit, artifacts=artifacts,
            **({"selection": selection} if selection is not None else {}))
    return destination


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("data/sgs"))
    parser.add_argument("--warehouse", type=Path, default=Path("data/warehouse/sgs"))
    parser.add_argument("--output", type=Path, default=Path("data/sgs/gold"))
    parser.add_argument("--target", choices=("local", "docker"), default="local")
    args = parser.parse_args()
    print(export(args.root, args.warehouse, args.output, args.target))


if __name__ == "__main__":
    main()
