"""Leitura dos inventários oficiais e indicadores de qualidade."""
from collections import Counter
import json

from src.orchestration.local import verified_plan
from src.orchestration.model_lifecycle import SNAPSHOT, digest, verify_files

INDEX = "data/reports/orchestration-official-hashes.log"
INDEX_HASH = "e1ad57224afdab39c562687747e2f771c45e79ae82f856d51d676974f99631b1"


def continuity(months):
    periods = {int(month[:4]) * 12 + int(month[-2:]) for month in months}
    return len(periods) == max(periods) - min(periods) + 1


def inspect(root):
    import pyarrow.parquet as pq

    index = root / INDEX
    if digest(index) != INDEX_HASH:
        raise ValueError("Índice de referências divergente")
    refs = [(line.split()[1], line.split()[0]) for line in index.read_text(encoding="utf-8-sig").splitlines()]
    verify_files(root, dict(refs))
    paths = [root / path for path, _ in refs]
    documents = [json.loads(path.read_bytes()) for path in paths]
    data = root / "data"
    scr = []
    for bronze, silver, path in ((documents[0], documents[2], paths[4]), (documents[1], documents[3], paths[5])):
        for entries in (bronze["competencies"], silver["competencies"]):
            verify_files(data, {entry["path"]: entry["sha256"] for entry in entries.values()})
        verified_plan(path.parent, "scr")
        latest = max(bronze["competencies"])
        missing = Counter()
        for entry in bronze["competencies"].values():
            missing.update(entry["missing"])
        manifest = json.loads(path.read_bytes())
        quality = pq.read_table(path.parent / manifest["products"]["mart_data_quality_monthly"]["file"],
                                columns=["alertas", "registros"]).to_pylist()
        if sum(r["registros"] for r in quality) != bronze["rows"]:
            raise ValueError("Contagem SCR divergente")
        scr.append({"snapshot": path.parent.name, "first": min(bronze["competencies"]), "last": latest,
                    "months": bronze["months"], "rows": bronze["rows"], "continuous": continuity(bronze["competencies"]),
                    "collected_at": bronze["competencies"][latest].get("stored_at_utc") or bronze["finished_at_utc"],
                    "nulls": dict(missing), "duplicate_keys": sum(len(x["duplicate_keys"]) for x in bronze["competencies"].values()),
                    "quality_alerts": sum(int(r["alertas"]) for r in quality),
                    "revisions": sorted(bronze.get("revisions", {})), "unavailable": bronze.get("unavailable", []),
                    "eligible_products": sorted(manifest["products"])})
    bronze, silver = documents[6:]
    sgs_root = data / "sgs"
    verify_files(sgs_root, {entry["path"]: entry["sha256"] for entry in bronze["chunks"]})
    verify_files(sgs_root, {entry["path"]: entry["sha256"] for entry in silver["series"].values()})
    folder = sgs_root / "gold/v1" / SNAPSHOT
    verified_plan(folder, "sgs")
    series = {}
    for code, entry in silver["series"].items():
        path = sgs_root / entry["path"]
        field = "competence"
        months = pq.read_table(path, columns=[field])[field].to_pylist()
        duplicates = len(months) - len(set(months))
        if duplicates or len(months) != entry["rows"]:
            raise ValueError("Grão SGS divergente")
        series[code] = {k: entry[k] for k in ("first", "last", "rows", "nulls", "zeros", "gaps", "availability_verified", "units")}
        series[code]["duplicates"] = duplicates
        series[code]["last_collection"] = max(chunk["collected_at"] for chunk in bronze["chunks"] if str(chunk["code"]) == code)
    if any(r["duplicate_keys"] or not r["continuous"] for r in scr):
        raise ValueError("Cobertura ou chave SCR divergente")
    return {"hashes_verified": len(refs), "scr": scr,
            "sgs": {"snapshot": SNAPSHOT, "series": series, "revisions": len(bronze["revisions"]),
                    "products": sorted(json.loads((folder/"manifest.json").read_bytes())["stable"]["products"])},
            "publication_calendar": "availability_unknown_until_verified"}
