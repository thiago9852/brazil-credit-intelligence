"""Prepara e publica apenas os snapshots Gold SCR aprovados."""

import argparse
import json
import os
from pathlib import Path

from azure.identity import AzureCliCredential
from src.analytics.sanitize import clean, review
from src.analytics.gold import PRODUCTS, canonical, sha, validate_dbt
from src.ingestion.scr import write_once
from src.ingestion.sgs import digest
from src.storage.azure_blob import AzureBlobStorage
from src.storage.publish_scr import transfer_isolated

APPROVED = {
    "historical": ("1fa5c61ffdd4f66c5e323352a0787bc75ea24876b3b765881427cebf60a43f68",
                   "34a495c051322e63cbc3cb0a8495b6e46b2560bebf7d990b87ff29a1295cbe85"),
    "incremental": ("0c20518345beb58898c46b5858468f12dc6c04106cf9d44c8cc0031dc98cc4d2",
                    "7c860ee6eaf8fa22d49299509da831a54cd35f84f7267e76f44c80252cd7d769"),
}
OFFICIAL = {
    "historical": ("scr-20261130T204840-994c351b",
                   "289efa1697e555c1c36bc3cfba9c6d1aa887392f52407f3aabbfb58479cad380",
                   "163c5aff58201279b26b2736ee848a2332f1a65f1077f900739f80569188ea62"),
    "incremental": ("scr-20261201T094758-a9b039615e2a4b389aed0bff9e71fd6d",
                    "afa162d4576066df5f1fde31b9e42e7ff2a1e678c30bf662c59dff1b4cb90532",
                    "0a4b49a445157fa9f0c3dcbc4fe74db095dba0ce87b0f3fb1cb3a3b3b72a7b56"),
}
PREFIX = "gold/scr/v1"


def prepare(data: Path, output: Path):
    objects, manifests, originals = {}, {}, {}
    for snapshot, (snapshot_id, original_hash) in APPROVED.items():
        original = data / PREFIX / snapshot / snapshot_id
        manifest_path = original / "manifest.json"
        if sha(manifest_path) != original_hash:
            raise ValueError("Manifesto Gold original divergente")
        manifest = json.loads(manifest_path.read_bytes())
        if manifest["snapshot_id"] != snapshot_id or manifest["products"].keys() != PRODUCTS.keys():
            raise ValueError("Inventário Gold divergente")
        originals[manifest_path] = original_hash
        originals_evidence = {}
        sanitized = {}
        for name, field in (("manifest.json", "manifest_sha256"), ("run_results.json", "run_results_sha256")):
            file = original / "evidence" / name
            checksum = sha(file)
            if checksum != manifest["dbt"][field]:
                raise ValueError("Evidência original divergente")
            originals[file] = checksum
            originals_evidence[name] = checksum
            evidence = json.loads(file.read_bytes())
            if name == "run_results.json":
                evidence["args"].pop("invocation_command", None)
            payload = canonical(clean(evidence))
            review(payload)
            sanitized[name] = payload
            manifest["dbt"][field] = digest(payload)
        identity = {"policy": "sanitized-v1", "snapshot_id": snapshot_id,
                    "original_manifest_sha256": original_hash, "original_evidence_sha256": originals_evidence,
                    "sanitized_evidence_sha256": {name: digest(body) for name, body in sanitized.items()}}
        publication = digest(canonical(identity))
        manifest["publication"] = {"id": publication, **identity}
        product_prefix = f"{snapshot}/{publication}"
        release = output / product_prefix
        for name, payload in sanitized.items():
            file = release / "evidence" / name
            write_once(file, payload)
            objects[f"{product_prefix}/evidence/{name}"] = (file, digest(payload))
        args = json.loads(sanitized["run_results.json"])["args"]["vars"]
        if args != {"publication_metrics": {"mart_data_coverage": ["coverage"],
                                            "mart_data_quality_monthly": PRODUCTS["mart_data_quality_monthly"]},
                    "analytical_snapshot": snapshot, "input_sha256": OFFICIAL[snapshot][2]}:
            raise ValueError("Argumentos da execução divergem do recorte aprovado")
        verified = validate_dbt(release / "evidence", args)
        if verified != manifest["dbt"]:
            raise ValueError("Evidências dbt sanitizadas divergem do manifesto")
        for model, item in manifest["products"].items():
            name = f"{model}.parquet"
            original_file = original / name
            if item["file"] != name or sha(original_file) != item["sha256"] or original_file.stat().st_size != item["bytes"]:
                raise ValueError("Parquet original divergente")
            originals[original_file] = item["sha256"]
            copy = release / name
            write_once(copy, original_file.read_bytes())
            objects[f"{product_prefix}/{name}"] = (copy, item["sha256"])
        body = canonical(manifest)
        review(body)
        file = release / "manifest.json"
        write_once(file, body)
        manifests[f"{product_prefix}/manifest.json"] = (file, digest(body))
    for key, (path, checksum) in (objects | manifests).items():
        if sha(path) != checksum:
            raise ValueError(f"Objeto local divergente: {key}")
    size = sum(path.stat().st_size for path, _ in (objects | manifests).values())
    if len(objects) != 8 or len(manifests) != 2 or abs(size - 2678290) > 2048:
        raise ValueError("Mudança relevante no inventário aprovado")
    return objects, manifests, originals, size


def official(data: Path, storage) -> dict:
    results = {}
    for snapshot, (name, bronze, silver) in OFFICIAL.items():
        bronze_path = (data / "reports" if snapshot == "historical" else data / "bronze/manifests") / f"{name}.json"
        silver_path = data / "silver/manifests" / f"v1-t1-{bronze}.json"
        for path, remote, expected in (
            (bronze_path, f"bronze/manifests/{name}-{bronze}.json", bronze),
            (silver_path, f"silver/manifests/{silver_path.name}", silver),
        ):
            if sha(path) != expected:
                raise ValueError("Manifesto oficial local divergente")
            results[remote] = storage.verify(remote, expected_sha256=expected)
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--publish", action="store_true")
    args = parser.parse_args()
    data = Path("data")
    objects, manifests, originals, size = prepare(data, data / "reports/gold-publication-v1")
    inventory = {f"{PREFIX}/{key}": {"bytes": path.stat().st_size, "sha256": checksum}
                 for key, (path, checksum) in (objects | manifests).items()}
    print(json.dumps({"objects": inventory, "bytes": size}), flush=True)
    if not args.publish:
        return
    os.environ.update(AZURE_STORAGE_ACCOUNT="live_disabled_account", AZURE_STORAGE_CONTAINER="live-disabled-container")
    with AzureCliCredential() as credential, AzureBlobStorage._connect(credential) as storage:
        before = official(data, storage)
        prior = set(storage.list_blobs(PREFIX + "/"))
        for remote in prior & inventory.keys():
            storage.verify(remote, expected_sha256=inventory[remote]["sha256"])
        for directory in {key.rsplit("/", 1)[0] + "/" for key in inventory if key.endswith("/manifest.json")
                          and "/evidence/" not in key}:
            if (prior - inventory.keys()) & {name for name in prior if name.startswith(directory)}:
                raise ValueError("Objeto não autorizado em prefixo de publicação")
        runs = []
        for attempt in (1, 2):
            transferred = transfer_isolated(storage, objects, manifests, PREFIX)
            summary = {"attempt": attempt, "receipts": transferred,
                       "sent_bytes": sum(r["bytes"] * r["put"] for r in transferred),
                       **{key: sum(r[key] for r in transferred) for key in ("put", "head", "get")}}
            print(json.dumps(summary), flush=True)
            runs.append(summary)
        if runs[1]["put"] or set(storage.list_blobs(PREFIX + "/")) != prior | inventory.keys():
            raise ValueError("Idempotência ou inventário remoto divergente")
        after = official(data, storage)
        if before != after or any(sha(p) != checksum for p, checksum in originals.items()):
            raise ValueError("Hash oficial ou original mudou")
        write_once(data / "reports/gold-publication-v1-receipt.json", canonical({
            "bytes": size, "objects": inventory, "official_before_after": after,
            "local_originals_verified": len(originals), "runs": runs, "list_calls": 2,
            "official_audit": {"head": 8, "get": 8}, "preexisting_gold_objects": len(prior),
        }))


if __name__ == "__main__":
    main()
