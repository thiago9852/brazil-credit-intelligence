"""Materializa e valida o snapshot Silver a partir de um manifesto Bronze."""

import argparse
import hashlib
import logging
from decimal import Decimal, localcontext
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any
from uuid import uuid4

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from src.ingestion.bronze import json_bytes, manifest_entries
from src.ingestion.scr import write_once
from src.storage.local import file_sha256, publish_file
from src.validation.scr import BALANCE_FIELDS, KEY_FIELDS, TEXT_FIELDS, InvalidResponse, parse_response

LOG = logging.getLogger(__name__)
SCHEMA_VERSION = "1"
TRANSFORM_VERSION = "1"
SOURCE_COLUMNS = (*KEY_FIELDS, "OPERACOES", *BALANCE_FIELDS)
FINANCIAL_TYPE = pa.decimal128(34, 2)
RESIDUAL_TYPE = pa.decimal128(38, 2)
REFERENCE_RESIDUAL = Decimal("0.04")
STATES = frozenset("AC AL AM AP BA CE DF ES GO MA MG MS MT NI PA PB PE PI PR RJ RN RO RR RS SC SE SP TO".split())
MODALITIES = frozenset({
    "Capital de Giro", "Cartão de Crédito", "Cheque Especial e Conta Garantida",
    "Comércio Exterior", "Empréstimo com Consignação em Folha",
    "Empréstimo sem Consignação em Folha",
    "Financiamento de Infraestrutura/Desenvolvimento/Projeto e Outros Créditos",
    "Habitacional", "Investimento", "Não Identificado", "Operações com Recebíveis",
    "Outros Créditos", "Rural e Agroindustrial", "Veículos",
})
SCHEMA = pa.schema([
    pa.field("DATA_BASE", pa.int32(), nullable=False),
    *(pa.field(name, pa.string(), nullable=name == "RISCO") for name in TEXT_FIELDS),
    pa.field("OPERACOES", pa.int64(), nullable=False),
    *(pa.field(name, FINANCIAL_TYPE, nullable=False) for name in BALANCE_FIELDS),
    pa.field("DATA", pa.date32(), nullable=False),
    pa.field("ANO", pa.int16(), nullable=False),
    pa.field("MES", pa.int8(), nullable=False),
    pa.field("CARTEIRA_A_VENCER", RESIDUAL_TYPE, nullable=False),
    pa.field("DIFERENCA_CARTEIRA", RESIDUAL_TYPE, nullable=False),
    pa.field("RESIDUO_ACIMA_0_04", pa.bool_(), nullable=False),
])
PARQUET_OPTIONS = {"compression": "zstd", "compression_level": 3, "write_page_checksum": True}


def validate_frame(frame: pd.DataFrame) -> None:
    if frame.duplicated(subset=list(KEY_FIELDS)).any():
        raise InvalidResponse("Chave candidata duplicada")
    for field in ("OPERACOES", *BALANCE_FIELDS):
        if (frame[field] < 0).any():
            raise InvalidResponse(f"Valores negativos em {field}")
    domains = {
        "CLIENTE": frame["CLIENTE"].isin({"PF", "PJ"}),
        "ESTADO": frame["ESTADO"].isin(STATES),
        "SUB_REGIAO": frame["SUB_REGIAO"].str.fullmatch(r"[0-9]{2}|NI", na=False),
        "MODALIDADE": frame["MODALIDADE"].isin(MODALITIES),
        "RISCO": frame["RISCO"].isna() | frame["RISCO"].isin({"AA-C", "D-H", "N/D"}),
    }
    for field, valid in domains.items():
        if not valid.all():
            raise InvalidResponse(f"Campo obrigatório em branco ou fora do domínio: {field}")


def transform_rows(
    rows: list[dict[str, Any]], month: int, bronze_hash: str,
) -> tuple[pa.Table, dict[str, Any]]:
    frame = pd.DataFrame.from_records(rows, columns=SOURCE_COLUMNS, coerce_float=False)
    validate_frame(frame)
    years, periods = np.divmod(frame["DATA_BASE"].to_numpy(dtype=np.int32), 100)
    dates = pd.to_datetime(frame["DATA_BASE"].map(str), format="%Y%m").dt.date
    with localcontext() as context:
        context.prec = 50
        due = [sum(map(Decimal, values)) for values in
               frame[list(BALANCE_FIELDS[1:-1])].itertuples(index=False, name=None)]
        residual = [Decimal(portfolio) - balance - Decimal(overdue)
                    for portfolio, balance, overdue in zip(frame["CARTEIRA"], due, frame[BALANCE_FIELDS[-1]],
                                                           strict=True)]
    alert = np.fromiter((abs(value) > REFERENCE_RESIDUAL for value in residual), dtype=np.bool_)
    schema = SCHEMA.with_metadata({
        "schema_version": SCHEMA_VERSION, "transform_version": TRANSFORM_VERSION, "bronze_sha256": bronze_hash,
    })
    values = {
        **{field: frame[field].tolist() for field in SOURCE_COLUMNS},
        "DATA": dates.tolist(), "ANO": years, "MES": periods,
        "CARTEIRA_A_VENCER": due, "DIFERENCA_CARTEIRA": residual, "RESIDUO_ACIMA_0_04": alert,
    }
    table = pa.Table.from_pydict(values, schema=schema)
    table.validate(full=True)
    for field in SOURCE_COLUMNS:
        if any(actual != original[field] for actual, original in zip(table[field].to_pylist(), rows, strict=True)):
            raise InvalidResponse(f"Conversão alterou os valores originais em {field}")
    expected_risk = {"AA-C", "D-H"} if month < 202501 else {None} if month < 202601 else {"N/D"}
    return table, {
        "residual_nonzero": sum(value != 0 for value in residual),
        "residual_above_0_04": int(np.count_nonzero(alert)),
        "risk_null": table["RISCO"].null_count,
        "risk_outside_expected_era": sum(row["RISCO"] not in expected_risk for row in rows),
        "geo_not_identified": int(np.count_nonzero((frame["ESTADO"] == "NI") | (frame["SUB_REGIAO"] == "NI"))),
        "modality_not_identified": int(np.count_nonzero(frame["MODALIDADE"] == "Não Identificado")),
    }


def validate_parquet(path: Path, expected: pa.Table) -> None:
    parquet = pq.ParquetFile(path, page_checksum_verification=True)
    with parquet:
        actual = parquet.read()
        actual.validate(full=True)
        if not actual.equals(expected, check_metadata=True):
            raise InvalidResponse("Conteúdo ou esquema Parquet diverge da transformação Bronze")
        for index in range(parquet.metadata.num_row_groups):
            group = parquet.metadata.row_group(index)
            if any(group.column(column).compression != "ZSTD" for column in range(group.num_columns)):
                raise InvalidResponse("Compressão Parquet fora do contrato")


def transform_partition(root: Path, month: int, source: dict[str, Any]) -> tuple[dict[str, Any], bool]:
    content = (root / source["path"]).read_bytes()
    if len(content) != source["bytes"] or hashlib.sha256(content).hexdigest() != source["sha256"]:
        raise InvalidResponse("Tamanho ou checksum do Bronze diverge do manifesto")
    rows = parse_response(content, month)
    if len(rows) != source["rows"]:
        raise InvalidResponse("Contagem Bronze diverge do manifesto")
    table, quality = transform_rows(rows, month, source["sha256"])
    year, period = divmod(month, 100)
    relative = Path("silver", "scr", f"year={year}", f"month={period:02d}",
                    f"v{SCHEMA_VERSION}-t{TRANSFORM_VERSION}", source["sha256"], "credit.parquet")
    path = root / relative
    reused = path.exists()
    if not reused:
        path.parent.mkdir(parents=True, exist_ok=True)
        with NamedTemporaryFile(dir=path.parent, delete=False) as stream:
            temporary = Path(stream.name)
        try:
            pq.write_table(table, temporary, **PARQUET_OPTIONS)
            validate_parquet(temporary, table)
            publish_file(temporary, path, file_sha256(temporary))
        finally:
            temporary.unlink(missing_ok=True)
    validate_parquet(path, table)
    return {
        "path": relative.as_posix(), "sha256": file_sha256(path), "bytes": path.stat().st_size,
        "rows": len(rows), "bronze_path": source["path"], "bronze_sha256": source["sha256"],
        "quality": quality,
    }, reused


def transform(root: Path, bronze_manifest: Path) -> tuple[Path, int]:
    run_id = uuid4().hex
    month = None
    digest = None
    try:
        content = bronze_manifest.read_bytes()
        digest = hashlib.sha256(content).hexdigest()
        source = manifest_entries(content)
        entries = {}
        reused = 0
        for month, entry in sorted(source.items()):
            entries[str(month)], reused_partition = transform_partition(root, month, entry)
            reused += reused_partition
        month = None
        path = root / "silver" / "manifests" / f"v{SCHEMA_VERSION}-t{TRANSFORM_VERSION}-{digest}.json"
        write_once(path, json_bytes({
            "schema_version": SCHEMA_VERSION, "transform_version": TRANSFORM_VERSION,
            "bronze_manifest_sha256": digest, "months": len(entries),
            "rows": sum(entry["rows"] for entry in entries.values()), "competencies": entries,
        }))
    except (ValueError, TypeError, KeyError, AttributeError, ArithmeticError, OSError, pa.ArrowException) as exc:
        write_once(root / "silver" / "quarantine" / f"{run_id}.json", json_bytes({
            "run_id": run_id, "competence": month, "bronze_manifest_sha256": digest,
            "error_type": type(exc).__name__, "reason": str(exc),
        }))
        raise
    return path, reused


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bronze_manifest", type=Path)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    try:
        path, reused = transform(args.data_dir, args.bronze_manifest)
    except (ValueError, TypeError, KeyError, AttributeError, ArithmeticError, OSError, pa.ArrowException) as exc:
        LOG.error("Publicação Silver bloqueada: %s", exc)
        return 1
    LOG.info("Manifesto Silver publicado em %s, partições reutilizadas: %s", path, reused)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
