"""Prepara o inventário verificado para importação local do BI."""
import csv
import hashlib
import io
import json
from decimal import Decimal
from pathlib import Path

import pyarrow.parquet as pq

from src.ingestion.scr import write_once
from src.monitoring.data import INDEX, INDEX_HASH
from src.mlops.import_tracking import FINAL, prepare
from src.forecasting.model_selection import APPROVED
from src.forecasting.final_evaluation import SELECTION
from src.orchestration.local import verified_plan
from src.orchestration.model_lifecycle import SNAPSHOT, canonical, digest, inspect_inputs, verify_files


def csv_bytes(rows):
    fields = sorted({k for row in rows for k in row})
    out = io.StringIO(newline="")
    writer = csv.DictWriter(out, fieldnames=fields, lineterminator="\n")
    writer.writeheader()
    writer.writerows({k: json.dumps(v, ensure_ascii=False, default=str) if isinstance(v, (list, dict)) else v
                      for k, v in row.items()} for row in rows)
    return out.getvalue().encode("utf-8-sig")


def build(root):
    index = root / INDEX
    if digest(index) != INDEX_HASH:
        raise ValueError("Índice oficial divergente")
    refs = {path: checksum for checksum, path in
            (line.split(maxsplit=1) for line in index.read_text(encoding="utf-8-sig").splitlines())}
    verify_files(root, refs)
    inspect_inputs(root, {"snapshot": SNAPSHOT, "manifest_sha256": None})
    prepare(root)
    inventory = []

    def inspect(path, label, snapshot):
        table = pq.read_table(path)
        date_columns = [name for name in ("competence", "competencia", "origem", "alvo") if name in table.column_names]
        code = "series_code" if "series_code" in table.column_names else None
        return {"product": label, "snapshot": snapshot, "path": path.relative_to(root).as_posix(),
                "sha256": digest(path), "rows": table.num_rows,
                "schema": {field.name: str(field.type) for field in table.schema},
                "coverage": {name: [str(min(values)), str(max(values))]
                             for name in date_columns if (values := [v for v in table[name].to_pylist() if v is not None])},
                "series": sorted(set(table[code].to_pylist()) - {None}) if code else [],
                "units": sorted(set(table["unit"].to_pylist()) - {None}) if "unit" in table.column_names else []}

    sgs = root / "data/sgs/gold/v1" / SNAPSHOT
    scr = [root / path for path in refs if path.startswith("data/gold/scr/")]
    for folder, source in [(p.parent, "scr") for p in scr] + [(sgs, "sgs")]:
        verified_plan(folder, source)
        path = folder / "manifest.json"
        refs[path.relative_to(root).as_posix()] = digest(path)
        manifest = json.loads(path.read_bytes())
        products = (manifest["stable"] if source == "sgs" else manifest)["products"]
        for name, item in sorted(products.items()):
            row = inspect(folder / (item.get("path") or item["file"]), name, folder.name)
            if row["rows"] != item["rows"]:
                raise ValueError("Contagem Gold divergente")
            inventory.append(row)

    base = root / "data/forecasting/v1"
    final = base / "final" / FINAL
    parquet = final / "previsoes.parquet"
    table = pq.read_table(parquet, columns=["modelo", "origem", "alvo", "h"])
    keys = {(r["modelo"], r["origem"], r["h"]) for r in table.to_pylist()}
    if table.num_rows != 99 or len(keys) != 99:
        raise ValueError("Grão da avaliação final divergente")
    inventory.append(inspect(parquet, "avaliacao_final", FINAL))
    selection = base / "selection" / SELECTION
    payloads = {}
    for name, path in {
        "metricas_baselines": base / APPROVED["5.1"][0] / "metricas.json",
        "metricas_suavizacao": base / APPROVED["5.2"][0] / "metricas.json",
        "metricas_elegiveis": selection / "metricas_elegiveis.json",
        "inelegiveis": selection / "inelegiveis.json",
        "inventario_experimental": selection / "inventario.json",
        "metricas_finais": final / "metricas.json",
    }.items():
        rows = json.loads(path.read_bytes(), parse_float=Decimal)
        refs[path.relative_to(root).as_posix()] = digest(path)
        content = csv_bytes(rows["metricas"] if name == "inelegiveis" else rows)
        payloads[name + ".csv"] = content
    identity = {"version": 1, "sources": refs, "parquets": inventory,
                "csv": {k: hashlib.sha256(v).hexdigest() for k, v in payloads.items()}}
    version = hashlib.sha256(canonical(identity)).hexdigest()
    output = root / "data/bi/v1" / version
    for name, body in payloads.items():
        write_once(output / name, body)
    write_once(output / "manifest.json", canonical(identity | {"id": version}))
    return output


if __name__ == "__main__":
    print(build(Path.cwd()).relative_to(Path.cwd()))
