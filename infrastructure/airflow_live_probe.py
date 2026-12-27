"""Valida a credencial dedicada e prepara apenas a referência aprovada."""

import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from src.ingestion.bronze import manifest_entries
from src.ingestion.scr import write_once
from src.storage.azure_blob import AzureBlobStorage

BASE = "bronze/manifests/scr-20261201T094758-a9b039615e2a4b389aed0bff9e71fd6d.json"
SOURCE = Path("/opt/airflow/input")
TARGET = Path("/opt/airflow/state/data")


def main() -> None:
    with TemporaryDirectory() as folder:
        path = Path(folder) / "probe.txt"
        body = b"Brazil Credit Intelligence - Airflow certificate probe v1\n"
        path.write_bytes(body)
        checksum = hashlib.sha256(body).hexdigest()
        name = f"metadata/smoke/airflow-{checksum}.txt"
        with AzureBlobStorage.from_airflow_certificate() as storage:
            assert storage.upload(path, name, expected_sha256=checksum) == checksum
            assert storage.upload(path, name, expected_sha256=checksum) == checksum
            assert list(storage.list_blobs(name)) == [name]
            downloaded = Path(folder) / "download.txt"
            assert storage.download(name, downloaded, expected_sha256=checksum) == checksum
            assert downloaded.read_bytes() == body
        print(f"Objeto sintético verificado: {name}; {len(body)} bytes")
    manifest = (SOURCE / BASE).read_bytes()
    digest = hashlib.sha256(manifest).hexdigest()
    if digest != "afa162d4576066df5f1fde31b9e42e7ff2a1e678c30bf662c59dff1b4cb90532":
        raise ValueError("Manifesto diverge da referência incremental aprovada")
    entries = manifest_entries(manifest)
    silver_manifest = f"silver/manifests/v1-t1-{digest}.json"
    silver = (SOURCE / silver_manifest).read_bytes()
    expected_silver = "0a4b49a445157fa9f0c3dcbc4fe74db095dba0ce87b0f3fb1cb3a3b3b72a7b56"
    if hashlib.sha256(silver).hexdigest() != expected_silver:
        raise ValueError("Manifesto Silver diverge da referência publicada")
    silver_entries = json.loads(silver)["competencies"]
    for month, entry in entries.items():
        for artifact in (entry, silver_entries[str(month)]):
            content = (SOURCE / artifact["path"]).read_bytes()
            if hashlib.sha256(content).hexdigest() != artifact["sha256"]:
                raise ValueError(f"Arquivo da referência inválido em {month}")
            write_once(TARGET / artifact["path"], content)
    write_once(TARGET / BASE, manifest)
    write_once(TARGET / silver_manifest, silver)
    print(f"Referência local verificada: {len(entries)} competências")


if __name__ == "__main__":
    main()
