"""Valida Bronze e publica Parquets SGS com decimais exatos."""

import argparse
from datetime import date, datetime
from decimal import Decimal, localcontext
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from src.ingestion.sgs import SERIES, digest, load_manifest, read_chunk, save_manifest
from src.storage.local import file_sha256, publish_file

VERSION = 1
SCHEMA = pa.schema([
    ("series_code", pa.int32()), ("competence", pa.date32()), ("original_value", pa.string()),
    ("value", pa.decimal128(38, 12)), ("unit", pa.string()), ("periodicity", pa.string()),
    ("collected_at", pa.timestamp("us", tz="UTC")), ("available_at", pa.timestamp("us", tz="UTC")),
    ("bronze_sha256", pa.string()), ("bronze_path", pa.string()), ("observation_version", pa.string()),
])


def row(code: int, month: date, raw: str | None, chunk: dict) -> dict:
    value = Decimal(raw) if raw is not None else None
    with localcontext() as context:
        context.prec = 80
        if value is not None and (value.adjusted() >= 26 or value != value.quantize(Decimal("0.000000000001"))):
            raise ValueError(f"Precisão excede o contrato: {code}/{month}")
    version = digest(f"{code}|{month.isoformat()}|{raw if raw is not None else 'null'}".encode())
    unit = SERIES[code][1]
    if code == 20539 and month >= date(2007, 3, 1):
        unit = "R$ milhões"
    return {"series_code": code, "competence": month, "original_value": raw, "value": value,
            "unit": unit, "periodicity": "monthly", "collected_at": datetime.fromisoformat(chunk["collected_at"]),
            "available_at": None, "bronze_sha256": chunk["sha256"], "bronze_path": chunk["path"],
            "observation_version": version}


def transform(root: Path, bronze: Path) -> Path:
    manifest = load_manifest(bronze)
    groups = {code: {} for code in manifest["codes"]}
    chunks = set()
    for chunk in manifest["chunks"]:
        key = (chunk["code"], chunk["year"])
        if key in chunks:
            raise ValueError("Janela SGS duplicada")
        chunks.add(key)
        group = groups[chunk["code"]]
        for month, value in read_chunk(root, chunk).items():
            if month in group:
                raise ValueError("Chave série/competência duplicada")
            group[month] = row(chunk["code"], month, value, chunk)

    entries = {}
    for code, group in groups.items():
        months = sorted(group)
        if not months:
            raise ValueError(f"Série sem dados: {code}")
        rows = [group[month] for month in months]
        table = pa.Table.from_pylist(rows, schema=SCHEMA)
        table.validate(full=True)
        for actual, expected in zip(table["value"].to_pylist(), rows, strict=True):
            if actual != expected["value"]:
                raise ValueError("Conversão decimal inexata")
        path = root / "silver" / f"v{VERSION}" / bronze.stem / f"{code}.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(dir=path.parent) as temporary:
            staged = Path(temporary) / path.name
            pq.write_table(table, staged, compression="zstd", compression_level=3, write_page_checksum=True)
            publish_file(staged, path, file_sha256(staged))
        with pq.ParquetFile(path, page_checksum_verification=True) as parquet:
            if not parquet.read().equals(table, check_metadata=True):
                raise ValueError("Parquet não corresponde ao Bronze")
        calendar = {m.year * 12 + m.month for m in months}
        missing = [f"{(i-1)//12:04d}-{(i-1)%12+1:02d}"
                   for i in range(min(calendar), max(calendar) + 1) if i not in calendar]
        entries[str(code)] = {"path": path.relative_to(root).as_posix(), "sha256": file_sha256(path),
                              "bytes": path.stat().st_size, "rows": len(rows), "nulls": table["value"].null_count,
                              "zeros": sum(r["value"] == 0 for r in rows), "gaps": missing,
                              "first": months[0].isoformat(), "last": months[-1].isoformat(),
                              "units": sorted({r["unit"] for r in rows}),
                              "availability_verified": 0}
    return save_manifest(root, "silver", {"source": "sgs", "layer": "silver", "version": VERSION,
                                          "bronze_manifest_sha256": bronze.stem, "series": entries})


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("data/sgs"))
    parser.add_argument("--bronze", type=Path, required=True)
    args = parser.parse_args()
    print(transform(args.root, args.bronze))


if __name__ == "__main__":
    main()
