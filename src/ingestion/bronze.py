"""Executa ingestão Bronze e prepara publicação imutável no Azure."""

import argparse
import hashlib
import json
import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

import requests

from src.ingestion.manifest import manifest_entries
from src.ingestion.scr import encode_decimal, recover_month, write_once
from src.validation.scr import EmptyResponse, months, validate_coverage

REFERENCE = "reports/scr-20261130T204840-994c351b.json"
LOG = logging.getLogger(__name__)


def json_bytes(value: dict) -> bytes:
    return (json.dumps(value, default=encode_decimal, ensure_ascii=False, sort_keys=True, indent=2)
            + "\n").encode("utf-8")


def verify_entries(root: Path, entries: dict[int, dict[str, Any]]) -> None:
    for month, expected in sorted(entries.items()):
        result = recover_month(root, month, False, True, pinned_sha256=expected["sha256"], strict=True)
        if any(result[field] != expected[field] for field in ("bytes", "rows")):
            raise ValueError(f"Contagem ou tamanho diverge do manifesto para {month}")


def ingest(
    root: Path, mode: str, start: int, end: int,
    *, base: Path | None = None, refresh: bool = False, reuse_unchanged: bool = False,
) -> Path:
    requested = months(start, end)
    started = datetime.now(UTC)
    run_id = f"scr-{started:%Y%m%dT%H%M%S}-{uuid4().hex}"
    entries = {}
    base_sha256 = None
    if base is not None:
        content = base.read_bytes()
        entries = manifest_entries(content)
        verify_entries(root, entries)
        base_sha256 = hashlib.sha256(content).hexdigest()
    results = dict(entries) if mode == "incremental" else {}
    unavailable = []
    revisions = {}
    for month in requested:
        previous = entries.get(month)
        if mode == "incremental" and previous is not None and not refresh:
            continue
        try:
            entry = recover_month(
                root, month, refresh or mode == "incremental", False,
                pinned_sha256=previous["sha256"] if previous and not refresh else None,
                strict=True,
            )
        except EmptyResponse:
            if mode == "incremental" and previous is None:
                LOG.info("Competência %s ainda sem linhas", month)
                unavailable.append(month)
                continue
            quarantine(root, run_id, month, "EmptyResponse")
            raise
        except (ValueError, OSError, requests.RequestException) as exc:
            quarantine(root, run_id, month, type(exc).__name__)
            raise
        if previous and entry["sha256"] != previous["sha256"]:
            revisions[str(month)] = {"previous": previous["sha256"], "current": entry["sha256"]}
        results[month] = entry
    if mode == "backfill":
        validate_coverage(results, requested)
    if not results:
        raise ValueError("Nenhuma competência disponível para publicar")
    if (reuse_unchanged and mode == "incremental" and base is not None and not unavailable
            and results.keys() == entries.keys()
            and all(row["sha256"] == entries[month]["sha256"] for month, row in results.items())):
        return base
    manifest = {
        "schema_version": 1,
        "run_id": run_id,
        "mode": mode,
        "started_at_utc": started.isoformat(),
        "finished_at_utc": datetime.now(UTC).isoformat(),
        "base_sha256": base_sha256,
        "requested": requested,
        "unavailable": unavailable,
        "revisions": revisions,
        "months": len(results),
        "rows": sum(item["rows"] for item in results.values()),
        "competencies": {str(month): result for month, result in results.items()},
    }
    path = root / "bronze" / "manifests" / f"{run_id}.json"
    write_once(path, json_bytes(manifest))
    return path


def quarantine(root: Path, run_id: str, month: int, reason: str) -> None:
    path = root / "bronze" / "quarantine" / run_id / f"{month}.json"
    write_once(path, json_bytes({"run_id": run_id, "competence": month, "error_type": reason}))


def publication_plan(root: Path, manifest: Path) -> dict[str, Any]:
    content = manifest.read_bytes()
    entries = manifest_entries(content)
    verify_entries(root, entries)
    checksum = hashlib.sha256(content).hexdigest()
    return {
        "manifest_sha256": checksum,
        "manifest_blob": f"bronze/manifests/{manifest.stem}-{checksum}.json",
        "hashes": {entry["path"]: entry["sha256"] for entry in entries.values()},
        "objects": len(entries) + 1,
        "bytes": sum(entry["bytes"] for entry in entries.values()) + len(content),
    }


def publish(root: Path, manifest: Path, approved_sha256: str) -> None:
    plan = publication_plan(root, manifest)
    if approved_sha256 != plan["manifest_sha256"]:
        raise ValueError("O SHA-256 aprovado não corresponde ao manifesto validado")
    from src.storage.azure_blob import AzureBlobStorage

    with AzureBlobStorage.from_env() as storage:
        for name, checksum in sorted(plan["hashes"].items()):
            storage.upload(root / name, name, expected_sha256=checksum)
        storage.upload(manifest, plan["manifest_blob"], expected_sha256=approved_sha256)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    commands = parser.add_subparsers(dest="command", required=True)
    for mode in ("incremental", "backfill"):
        command = commands.add_parser(mode)
        command.add_argument("--start", required=True, type=int)
        command.add_argument("--end", required=True, type=int)
        command.add_argument("--base", type=Path, help="Manifesto anterior para fixar versões")
        command.add_argument("--refresh", action="store_true")
    for name in ("plan", "publish"):
        command = commands.add_parser(name)
        command.add_argument("manifest", type=Path)
        if name == "publish":
            command.add_argument("--approved-sha256", required=True)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        if args.command == "plan":
            print(json_bytes(publication_plan(args.data_dir, args.manifest)).decode("utf-8"))
        elif args.command == "publish":
            from src.storage.azure_blob import StorageError

            try:
                publish(args.data_dir, args.manifest, args.approved_sha256)
            except StorageError as exc:
                LOG.error("%s", exc)
                return 1
        else:
            base = args.base
            if base is None and args.command == "incremental":
                base = args.data_dir / REFERENCE
            print(ingest(args.data_dir, args.command, args.start, args.end,
                         base=base, refresh=args.refresh))
    except (ValueError, TypeError, KeyError, OSError, requests.RequestException) as exc:
        LOG.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
