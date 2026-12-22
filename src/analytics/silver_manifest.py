"""Valida a seleção oficial de Parquets Silver antes de abrir o banco."""

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
import re

import pyarrow as pa
import pyarrow.parquet as pq

from src.validation.scr import BALANCE_FIELDS, KEY_FIELDS, months


@dataclass(frozen=True)
class Reference:
    bronze: str
    silver: str
    end: int
    rows: int


REFERENCES = {
    "historical": Reference("289efa1697e555c1c36bc3cfba9c6d1aa887392f52407f3aabbfb58479cad380",
                            "163c5aff58201279b26b2736ee848a2332f1a65f1077f900739f80569188ea62", 202608, 212440),
    "incremental": Reference("afa162d4576066df5f1fde31b9e42e7ff2a1e678c30bf662c59dff1b4cb90532",
                             "0a4b49a445157fa9f0c3dcbc4fe74db095dba0ce87b0f3fb1cb3a3b3b72a7b56", 202610, 215686),
}

SCHEMA = pa.schema([
    pa.field("DATA_BASE", pa.int32(), nullable=False),
    *(pa.field(name, pa.string(), nullable=name == "RISCO") for name in KEY_FIELDS[1:]),
    pa.field("OPERACOES", pa.int64(), nullable=False),
    *(pa.field(name, pa.decimal128(34, 2), nullable=False) for name in BALANCE_FIELDS),
    pa.field("DATA", pa.date32(), nullable=False),
    pa.field("ANO", pa.int16(), nullable=False),
    pa.field("MES", pa.int8(), nullable=False),
    pa.field("CARTEIRA_A_VENCER", pa.decimal128(38, 2), nullable=False),
    pa.field("DIFERENCA_CARTEIRA", pa.decimal128(38, 2), nullable=False),
    pa.field("RESIDUO_ACIMA_0_04", pa.bool_(), nullable=False),
])


@dataclass(frozen=True)
class Partition:
    month: int
    path: Path
    relative: str
    sha256: str
    bronze_sha256: str
    rows: int
    alerts: int
    table: pa.Table


def inside(root: Path, relative: str) -> Path:
    path = root / relative
    if path.resolve(strict=True) != path:
        raise ValueError(f"Caminho redirecionado: {relative}")
    return path


def resolve(root: Path, snapshot: str, *, selection=None) -> tuple[Reference, list[Partition]]:
    root = root.resolve(strict=True)
    if selection is None:
        reference = REFERENCES[snapshot]
        path = inside(root, f"silver/manifests/v1-t1-{reference.bronze}.json")
        expected = months(202001, reference.end)
        bronze_entries = None
    else:
        from src.ingestion.manifest import manifest_entries

        # A reconstrução Silver a partir do Bronze ocorre na autorização (src.orchestration.policy),
        # cujo resultado fica vinculado aos mesmos SHA-256 reverificados aqui.
        selection.verify(root, "scr")
        path = selection.silver
        if path != root / f"silver/manifests/v1-t1-{selection.bronze_hash}.json":
            raise ValueError("Silver SCR fora da linhagem selecionada")
        manifest = json.loads(path.read_bytes())
        bronze_entries = manifest_entries(selection.bronze.read_bytes())
        expected = sorted(bronze_entries)
        reference = Reference(selection.bronze_hash, selection.silver_hash, expected[-1], manifest["rows"])
    payload = path.read_bytes()
    if hashlib.sha256(payload).hexdigest() != reference.silver:
        raise ValueError("SHA-256 do manifesto incompatível")
    manifest = json.loads(payload)
    entries = manifest["competencies"]
    if (manifest["schema_version"], manifest["transform_version"], manifest["bronze_manifest_sha256"],
        manifest["months"], manifest["rows"], sorted(entries)) != (
        "1", "1", reference.bronze, len(expected), reference.rows, list(map(str, expected))
    ):
        raise ValueError("Contrato do manifesto incompatível")
    partitions = []
    for month in expected:
        entry = entries[str(month)]
        bronze = entry["bronze_sha256"]
        if not re.fullmatch(r"[0-9a-f]{64}", bronze):
            raise ValueError(f"Hash Bronze inválido em {month}")
        year, period = divmod(month, 100)
        prefix = f"scr/year={year}/month={period:02d}"
        relative = f"silver/{prefix}/v1-t1/{bronze}/credit.parquet"
        if entry["path"] != relative or entry["bronze_path"] != f"bronze/{prefix}/{bronze}.json":
            raise ValueError(f"Caminho de partição não autorizado em {month}")
        file = inside(root, relative)
        content = file.read_bytes()
        if (len(content), hashlib.sha256(content).hexdigest()) != (entry["bytes"], entry["sha256"]):
            raise ValueError(f"Integridade Parquet inválida em {month}")
        with pq.ParquetFile(pa.BufferReader(content), page_checksum_verification=True) as parquet:
            table = parquet.read()
        table.validate(full=True)
        metadata = {b"schema_version": b"1", b"transform_version": b"1", b"bronze_sha256": bronze.encode()}
        if (not table.schema.equals(SCHEMA) or table.schema.metadata != metadata
            or table.num_rows != entry["rows"] or set(table["DATA_BASE"].to_pylist()) != {month}):
            raise ValueError(f"Contrato Parquet inválido em {month}")
        if bronze_entries is not None:
            upstream = bronze_entries[month]
            body = inside(root, upstream["path"]).read_bytes()
            if (len(body), hashlib.sha256(body).hexdigest(), upstream["sha256"], upstream["rows"]) != (
                upstream["bytes"], bronze, bronze, table.num_rows
            ):
                raise ValueError(f"Integridade Bronze inválida em {month}")
        partitions.append(Partition(month, file, relative, entry["sha256"], bronze, entry["rows"],
                                    entry["quality"]["residual_above_0_04"], table))
    if sum(part.rows for part in partitions) != reference.rows:
        raise ValueError("Contagem total incompatível")
    return reference, partitions
