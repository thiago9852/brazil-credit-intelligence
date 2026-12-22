"""Publica recortes Bronze/Silver validados, com manifestos no final."""

import argparse
import hashlib
import json
import os
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from time import perf_counter
from uuid import uuid4

from src.ingestion.bronze import json_bytes, manifest_entries
from src.ingestion.scr import write_once
from src.storage.azure_blob import AzureBlobStorage, BlobMissing, StorageError
from src.storage.local import file_sha256
from src.transformation.silver import SCHEMA_VERSION, TRANSFORM_VERSION, transform


def plan(root: Path, bronze_manifests: list[Path]) -> tuple[dict, dict]:
    objects, manifests = {}, {}
    for source in bronze_manifests:
        body = source.read_bytes()
        digest = hashlib.sha256(body).hexdigest()
        bronze = manifest_entries(body)
        silver_path, _ = transform(root, source)
        silver = json.loads(silver_path.read_bytes())
        if file_sha256(source) != digest or silver["bronze_manifest_sha256"] != digest:
            raise ValueError("Manifesto Bronze mudou durante a preparação")
        for month, entry in bronze.items():
            result = silver["competencies"][str(month)]
            year, period = divmod(month, 100)
            expected = (f"silver/scr/year={year}/month={period:02d}/"
                        f"v{SCHEMA_VERSION}-t{TRANSFORM_VERSION}/{entry['sha256']}/credit.parquet")
            if (result["path"], result["bronze_sha256"], result["rows"]) != (
                expected, entry["sha256"], entry["rows"],
            ):
                raise ValueError(f"Linhagem Silver inválida em {month}")
            for item in (entry, result):
                name = item["path"]
                pair = (root / name, item["sha256"])
                if name in objects and objects[name] != pair:
                    raise ValueError(f"Hashes incompatíveis para {name}")
                objects[name] = pair
        manifests[f"bronze/manifests/{source.stem}-{digest}.json"] = (source, digest)
        manifests[f"silver/manifests/{silver_path.name}"] = (silver_path, file_sha256(silver_path))
    return objects, manifests


def transfer(storage, objects: dict, manifests: dict, *, verify_only: bool, workers: int = 6) -> None:
    def send(item):
        name, (path, checksum) = item
        if verify_only:
            storage.verify(name, expected_sha256=checksum)
        else:
            storage.upload(path, name, expected_sha256=checksum)

    with ThreadPoolExecutor(max_workers=workers) as executor:
        list(executor.map(send, sorted(objects.items())))
    for item in sorted(manifests.items()):
        send(item)


def isolated_snapshot(root: Path, run: Path) -> Path:
    """Separa metadados da consulta da identidade estável dos dados de teste."""
    entries = manifest_entries(run.read_bytes())
    snapshot = {
        "schema_version": 1,
        "months": len(entries),
        "rows": sum(entry["rows"] for entry in entries.values()),
        "competencies": {
            str(month): {key: entry[key] for key in ("url", "path", "sha256", "bytes", "rows")}
            for month, entry in entries.items()
        },
    }
    body = json_bytes(snapshot)
    destination = root / "bronze" / "manifests" / f"snapshot-{hashlib.sha256(body).hexdigest()}.json"
    write_once(destination, body)
    return destination


def transfer_isolated(storage, objects: dict, manifests: dict, prefix: str) -> list[dict]:
    """Verifica cada objeto existente antes de decidir se precisa de PUT."""
    receipts = []
    for category, items in (("data", objects), ("manifest", manifests)):
        for name, (path, checksum) in sorted(items.items()):
            remote = f"{prefix}/{name}"
            if file_sha256(path) != checksum:
                raise ValueError(f"Hash local diverge do plano: {name}")
            try:
                checked = storage.verify(remote, expected_sha256=checksum)
                put = 0
            except BlobMissing:
                checked = storage.upload(path, remote, expected_sha256=checksum)
                put = 1
            if checked != checksum:
                raise StorageError(f"Hash remoto diverge do plano: {name}")
            receipts.append({
                "name": remote, "kind": category, "bytes": path.stat().st_size,
                "local_sha256": checksum, "remote_sha256": checked,
                "put": put, "head": 1 + put, "get": 1,
            })
    return receipts


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bronze", nargs="+", type=Path)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--verify-only", action="store_true")
    args = parser.parse_args()
    if (os.getenv("AZURE_STORAGE_ACCOUNT"), os.getenv("AZURE_STORAGE_CONTAINER")) != (
        "live_disabled_account", "live-disabled-container",
    ):
        parser.error("Destino aprovado: live_disabled_account/live-disabled-container")
    started = perf_counter()
    try:
        objects, manifests = plan(args.data_dir, args.bronze)
        size = sum(path.stat().st_size for path, _ in (objects | manifests).values())
        with AzureBlobStorage.from_env() as storage:
            transfer(storage, objects, manifests, verify_only=args.verify_only)
    except (ValueError, KeyError, OSError, StorageError) as exc:
        parser.exit(1, f"{exc}\n")
    report = {
        "completed_utc": datetime.now(UTC).isoformat(),
        "duration_seconds": round(perf_counter() - started, 2),
        "verify_only": args.verify_only,
        "data_objects": len(objects), "manifest_objects": len(manifests),
        "verified_payload_bytes": size,
        "put_attempts_logical": 0 if args.verify_only else len(objects) + len(manifests),
        "head_logical": len(objects) + len(manifests),
        "get_logical": len(objects) + len(manifests),
        "manifests": {name: checksum for name, (_, checksum) in manifests.items()},
    }
    path = args.data_dir / "reports" / f"azure-scr-{uuid4().hex}.json"
    write_once(path, json_bytes(report))
    print(path)
    print(json_bytes(report).decode())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
