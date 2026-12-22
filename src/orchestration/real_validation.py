"""Manual fixed-window smoke check. Only receipts may be written remotely."""

from datetime import date
import hashlib
import json
import os
from pathlib import Path

from src.analytics.gold import canonical, sha
from src.analytics.publish_gold import APPROVED, OFFICIAL
from src.analytics.publish_sgs import LAYERS, SNAPSHOT, plan, scr_audit
from src.analytics.sanitize import review
from src.analytics.sgs_build import BRONZE, SILVER
from src.ingestion.bronze import ingest
from src.ingestion.scr import request_month, write_once
from src.ingestion.sgs import API, records
from src.orchestration.policy import authorize, state_root
from src.storage.azure_blob import AzureBlobStorage, BlobMissing
from src.transformation.silver import transform


def local_references(data: Path) -> dict:
    files = {}
    for label, (name, bronze, silver) in OFFICIAL.items():
        gold_id, gold_hash = APPROVED[label]
        files.update({
            ("reports" if label == "historical" else "bronze/manifests") + f"/{name}.json": bronze,
            f"silver/manifests/v1-t1-{bronze}.json": silver,
            f"gold/scr/v1/{label}/{gold_id}/manifest.json": gold_hash,
        })
    files.update({f"sgs/{layer}/manifests/{digest}.json": digest
                  for layer, digest in (("bronze", BRONZE), ("silver", SILVER))})
    for relative, digest in files.items():
        if sha(data / relative) != digest:
            raise ValueError("Referência oficial divergente")
    for label, (gold_id, _) in APPROVED.items():
        directory = data / f"gold/scr/v1/{label}/{gold_id}"
        gold = json.loads((directory / "manifest.json").read_bytes())
        inventory = {item["file"]: item["sha256"] for item in gold["products"].values()}
        inventory.update({"evidence/manifest.json": gold["dbt"]["manifest_sha256"],
                          "evidence/run_results.json": gold["dbt"]["run_results_sha256"]})
        if any(sha(directory / name) != digest for name, digest in inventory.items()):
            raise ValueError("Objeto Gold SCR oficial divergente")
    return files


def observe(source: str, data: Path, root: Path) -> dict:
    if source == "scr":
        bronze = ingest(root, "backfill", 202610, 202610, refresh=True)
        silver, _ = transform(root, bronze)
        selected = authorize("scr", root, bronze, silver, origin="approved_incremental", environment="official")
        entry = json.loads(silver.read_bytes())["competencies"]["202610"]
        reference = json.loads((data / f"silver/manifests/v1-t1-{OFFICIAL['incremental'][1]}.json").read_bytes())
        old = reference["competencies"]["202610"]
        return {"window": ["2026-10"], "rows": entry["rows"], "reference_rows": old["rows"],
                "response_sha256": entry["bronze_sha256"], "reference_sha256": old["bronze_sha256"],
                "parquet_sha256": entry["sha256"], "reference_parquet_sha256": old["sha256"],
                "selection": selected.document(), "matches": entry == old}
    start, end = date(2026, 9, 1), date(2026, 10, 31)
    body = request_month(API.format(code=20539) + "?formato=json&dataInicial=01/09/2026&dataFinal=31/10/2026")
    digest = hashlib.sha256(body).hexdigest()
    write_once(root / "bronze" / f"{digest}.json", body)
    values = {key.isoformat(): value for key, value in records(body, start, end).items()}
    import pyarrow.parquet as pq

    path = data / "sgs" / f"silver/v1/{BRONZE}/20539.parquet"
    official = {row["competence"].isoformat(): row["original_value"]
                for row in pq.ParquetFile(path).read().to_pylist() if start <= row["competence"] <= end}
    return {"series": 20539, "window": ["2026-09", "2026-10"], "rows": len(values),
            "response_sha256": digest, "values": values, "reference_values": official,
            "reference_silver": SILVER, "reference_bronze": BRONZE,
            "policy": "comparison_only", "matches": len(official) == 2 and values == official}


def verify_run(source: str, run: str) -> dict:
    if source not in {"scr", "sgs"} or os.getenv("BCI_REAL_SMOKE") != "1":
        raise ValueError("Modo de validação real exige configuração dedicada")
    if (os.getenv("AZURE_STORAGE_ACCOUNT"), os.getenv("AZURE_STORAGE_CONTAINER")) != ("live_disabled_account", "live-disabled-container"):
        raise ValueError("Conta ou container fora do escopo")
    data = Path(os.environ["BCI_OFFICIAL_DATA"]).resolve(strict=True)
    key = hashlib.sha256(run.encode()).hexdigest()
    root = (state_root() / "real-smoke" / source / key).resolve()
    if root.is_relative_to(data) or data.is_relative_to(root):
        raise ValueError("Estado de validação conflita com a referência")
    before = local_references(data)
    outputs, _ = plan(data)
    observed = observe(source, data, root)
    with AzureBlobStorage.from_airflow_certificate() as storage:
        if source == "scr":
            remote = scr_audit(data, storage)
            official_entry = json.loads((data / f"silver/manifests/v1-t1-{OFFICIAL['incremental'][1]}.json").read_bytes())
            entry = official_entry["competencies"]["202610"]
            for label in ("bronze", "silver"):
                path = entry["bronze_path" if label == "bronze" else "path"]
                remote[path] = storage.verify(path, expected_sha256=entry["bronze_sha256" if label == "bronze" else "sha256"])
        else:
            remote = {}
            for layer, (_, _, expected) in outputs.items():
                existing = set(storage.list_blobs(LAYERS[layer][0] + "/"))
                if existing != expected.keys():
                    raise ValueError("Inventário SGS remoto divergente")
                for path, item in expected.items():
                    remote[path] = storage.verify(path, expected_sha256=item["sha256"])
    if before != local_references(data):
        raise ValueError("Referências oficiais alteradas durante a validação")
    report = {"source": source, "run": run, "key": key, "official": before, "remote": remote,
              "authentication": "CertificateCredential", "observation": observed, "official_put": 0,
              "gold_sgs_reference": SNAPSHOT}
    payload = canonical(report)
    review(payload)
    write_once(root / "receipt.json", payload)
    return {"key": key, "matches": observed["matches"], "rows": observed["rows"],
            "verified_objects": len(remote), "receipt_sha256": sha(root / "receipt.json")}


def upload_receipt(source: str, key: str, *, verify_only: bool) -> dict:
    if (source not in {"scr", "sgs"} or len(key) != 64 or any(c not in "0123456789abcdef" for c in key)
        or os.getenv("BCI_REAL_SMOKE") != "1"
        or (os.getenv("AZURE_STORAGE_ACCOUNT"), os.getenv("AZURE_STORAGE_CONTAINER")) != ("live_disabled_account", "live-disabled-container")):
        raise ValueError("Publicação de teste fora do escopo")
    path = state_root() / "real-smoke" / source / key / "receipt.json"
    payload = path.read_bytes()
    document = json.loads(payload)
    review(payload)
    if (document["key"], document["source"], document["observation"]["matches"]) != (key, source, True):
        raise ValueError("Recibo incompatível ou fonte revisada")
    remote = f"metadata/smoke/orchestration/{source}/{key}/receipt.json"
    digest = sha(path)
    created = False
    with AzureBlobStorage.from_airflow_certificate() as storage:
        try:
            storage.verify(remote, expected_sha256=digest)
        except BlobMissing:
            if verify_only:
                raise
            storage.upload(path, remote, expected_sha256=digest)
            created = True
    return {"object": remote, "sha256": digest, "bytes": len(payload), "put": int(created),
            "head": 2 if created else 1, "get": 1}
