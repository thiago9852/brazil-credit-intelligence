"""Gerar a proposta de publicação BI a partir de referências já verificadas."""
import hashlib
import json
from pathlib import Path

from src.analytics.bi_prepare import build
from src.ingestion.scr import write_once
from src.orchestration.model_lifecycle import canonical, digest, verify_files


def prepare(root):
    base = build(root)
    manifest = json.loads((base / "manifest.json").read_bytes())
    reports = root / "data/reports"
    sgs = json.loads((reports / "sgs-azure-publication-v1.json").read_bytes())["runs"][-1]["gold"]["items"]
    scr = json.loads((reports / "gold-publication-v1-receipt.json").read_bytes())["objects"]
    remote = {r["name"]: {"bytes": r["bytes"], "sha256": r["remote_sha256"]} for r in sgs} | scr
    products = []
    for row in manifest["parquets"]:
        if row["product"] == "avaliacao_final":
            final = row
            continue
        matches = [blob for blob, obj in remote.items() if obj["sha256"] == row["sha256"]
                   and blob.endswith("/" + Path(row["path"]).name)
                   and blob.startswith("gold/sgs/" if "data/sgs/" in row["path"] else
                                       "gold/scr/v1/" + Path(row["path"]).parts[4] + "/")]
        if len(matches) != 1:
            raise ValueError("Parquet sem correspondência única no recibo")
        blob = matches[0]
        prefix = blob.split("/research/")[0] if "/research/" in blob else blob.rsplit("/", 1)[0]
        marker = prefix + "/manifest.json"
        products.append(row | {"blob": blob, "bytes": remote[blob]["bytes"],
                               "publication_manifest": marker, "publication_sha256": remote[marker]["sha256"]})
    source = root / final["path"]
    if digest(source) != final["sha256"] or final["rows"] != 99:
        raise ValueError("Avaliação final divergente")
    verify_files(base, manifest["csv"])
    sources = {name: base / name for name in manifest["csv"]} | {"avaliacao_final.parquet": source}
    details = {name: {"source": p.relative_to(root).as_posix(), "bytes": p.stat().st_size,
                      "sha256": digest(p)} for name, p in sources.items()}
    identity = {"version": 1, "bi_7_1": base.name, "gold": products, "files": details,
                "final_evaluation": final, "usage": "retrospective_univariate_revised_only"}
    snapshot = hashlib.sha256(canonical(identity)).hexdigest()
    output = root / "data/bi/service/v1" / snapshot
    for name, path in sources.items():
        write_once(output / name, path.read_bytes())
    write_once(output / "manifest.json", canonical(identity | {"id": snapshot, "prefix": f"bi/v1/{snapshot}/"}))
    return output


if __name__ == "__main__":
    output = prepare(Path.cwd())
    print(output.relative_to(Path.cwd()))
    print(sum(p.stat().st_size for p in output.iterdir()), len(list(output.iterdir())))
