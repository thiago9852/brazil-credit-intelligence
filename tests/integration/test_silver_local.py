import hashlib
import json
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from src.ingestion.bronze import json_bytes
from src.transformation.silver import transform
from src.validation.scr import BALANCE_FIELDS, InvalidResponse


def bronze_manifest(root: Path, months: dict[int, int], name: str) -> Path:
    entries = {}
    for month, operations in months.items():
        row = {
            **dict.fromkeys(BALANCE_FIELDS, 0),
            "DATA_BASE": month, "CLIENTE": "PF", "ESTADO": "SP", "SUB_REGIAO": "01",
            "MODALIDADE": "Habitacional", "RISCO": "N/D", "OPERACOES": operations, "CARTEIRA": 19,
        }
        payload = json_bytes({"value": [row]})
        checksum = hashlib.sha256(payload).hexdigest()
        year, period = divmod(month, 100)
        relative = f"bronze/scr/year={year}/month={period:02d}/{checksum}.json"
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(payload)
        entries[str(month)] = {"rows": 1, "bytes": len(payload), "path": relative, "sha256": checksum}
    manifest = root / name
    manifest.write_bytes(json_bytes({"competencies": entries, "months": len(entries), "rows": len(entries)}))
    return manifest


def test_local_parquet_reuses_partitions_and_preserves_revision(tmp_path):
    base = bronze_manifest(tmp_path, {202601: 1}, "base.json")
    first, reused = transform(tmp_path, base)
    assert reused == 0
    first_entry = json.loads(first.read_bytes())["competencies"]["202601"]
    original = tmp_path / first_entry["path"]
    assert "year=2026/month=01" in original.as_posix()
    original_bytes = original.read_bytes()
    assert hashlib.sha256(original_bytes).hexdigest() == first_entry["sha256"]
    assert transform(tmp_path, base) == (first, 1)
    growth = bronze_manifest(tmp_path, {202601: 1, 202602: 2}, "growth.json")
    _, reused = transform(tmp_path, growth)
    assert reused == 1
    revision = bronze_manifest(tmp_path, {202601: 3, 202602: 2}, "revision.json")
    new, reused = transform(tmp_path, revision)
    assert reused == 1
    revised_entry = json.loads(new.read_bytes())["competencies"]["202601"]
    assert revised_entry["path"] != first_entry["path"]
    assert original.read_bytes() == original_bytes
    with pq.ParquetFile(tmp_path / revised_entry["path"]) as file:
        assert file.read()["OPERACOES"].to_pylist() == [3]
        assert file.schema_arrow.metadata[b"bronze_sha256"].decode() == revised_entry["bronze_sha256"]


def test_failure_quarantine_and_recovery(tmp_path):
    manifest = bronze_manifest(tmp_path, {202601: 1, 202602: 2}, "source.json")
    entries = json.loads(manifest.read_bytes())["competencies"]
    damaged = tmp_path / entries["202602"]["path"]
    original = damaged.read_bytes()
    damaged.write_bytes(b"truncado")
    with pytest.raises(InvalidResponse, match="checksum"):
        transform(tmp_path, manifest)
    assert not list((tmp_path / "silver/manifests").glob("*.json"))
    quarantine, = (tmp_path / "silver/quarantine").glob("*.json")
    assert json.loads(quarantine.read_bytes())["competence"] == 202602
    damaged.write_bytes(original)
    recovered, reused = transform(tmp_path, manifest)
    assert reused == 1
    assert json.loads(recovered.read_bytes())["rows"] == 2


def test_corrupt_parquet_blocks_new_manifest(tmp_path):
    base = bronze_manifest(tmp_path, {202601: 1}, "base.json")
    good, _ = transform(tmp_path, base)
    entry = json.loads(good.read_bytes())["competencies"]["202601"]
    partition = tmp_path / entry["path"]
    partition.write_bytes(b"Parquet incompleto")
    next_manifest = bronze_manifest(tmp_path, {202601: 1, 202602: 2}, "new.json")
    with pytest.raises(ValueError):
        transform(tmp_path, next_manifest)
    assert list((tmp_path / "silver/manifests").glob("*.json")) == [good]
    assert partition.read_bytes() == b"Parquet incompleto"
