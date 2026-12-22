"""Ingestão mensal SGS em snapshots locais independentes do SCR."""

import argparse
from calendar import monthrange
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from hashlib import sha256
import json
import logging
from pathlib import Path

from src.ingestion.scr import request_month, write_once

SERIES = {
    20539: (1988, "unidades monetárias correntes"),
    20540: (2007, "R$ milhões"),
    20541: (2007, "R$ milhões"),
    20542: (2007, "R$ milhões"),
    20593: (2007, "R$ milhões"),
    21082: (2011, "%"),
    20714: (2011, "% a.a."),
    4390: (1986, "% a.m."),
    24364: (2003, "índice (2022=100)"),
}
API = "https://api.bcb.gov.br/dados/serie/bcdata.sgs.{code}/dados"
LOG = logging.getLogger(__name__)


def digest(content: bytes) -> str:
    return sha256(content).hexdigest()


def save_manifest(root: Path, layer: str, manifest: dict) -> Path:
    payload = (json.dumps(manifest, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode()
    path = root / layer / "manifests" / f"{digest(payload)}.json"
    write_once(path, payload)
    return path


def load_manifest(path: Path) -> dict:
    payload = path.read_bytes()
    if digest(payload) != path.stem:
        raise ValueError("Hash do manifesto SGS divergente")
    manifest = json.loads(payload)
    if manifest["source"] != "sgs" or manifest["version"] != 1 or manifest["layer"] != "bronze":
        raise ValueError("Contrato Bronze SGS inválido")
    return manifest


def records(payload: bytes, start: date, end: date) -> dict[date, str | None]:
    raw = json.loads(payload, parse_float=str, parse_int=str)
    if not isinstance(raw, list):
        raise ValueError("Resposta BCData não é uma lista")
    parsed = {}
    for item in raw:
        if not isinstance(item, dict) or set(item) != {"data", "valor"}:
            raise ValueError("Esquema do registro BCData inválido")
        observed = datetime.strptime(item["data"], "%d/%m/%Y").date()
        month = observed.replace(day=1)
        if not start <= observed <= end or month in parsed:
            raise ValueError("Mês duplicado ou fora da consulta")
        value = item["valor"]
        if value is not None:
            try:
                if not isinstance(value, str) or not Decimal(value).is_finite():
                    raise ValueError("Valor SGS inválido")
            except InvalidOperation as exc:
                raise ValueError("Decimal SGS inválido") from exc
        parsed[month] = value
    return parsed


def read_chunk(root: Path, entry: dict) -> dict:
    code = int(entry["code"])
    year = int(entry["year"])
    checksum = entry["sha256"]
    expected = f"bronze/raw/{code}/{year}/{checksum}.json"
    path = root / expected
    if (len(checksum) != 64 or any(x not in "0123456789abcdef" for x in checksum)
        or entry["path"] != expected or path.resolve() != path.absolute()):
        raise ValueError("Caminho Bronze inválido")
    payload = path.read_bytes()
    if digest(payload) != checksum or len(payload) != entry["bytes"]:
        raise ValueError("Integridade Bronze inválida")
    rows = records(payload, date(year, 1, 1), date.fromisoformat(entry["end"]))
    if len(rows) != entry["rows"]:
        raise ValueError("Contagem Bronze inválida")
    return rows


def collect(root: Path, cutoff: date, codes: list[int], *, base: Path | None = None,
            overlap_years: int = 2, start_year: int | None = None) -> Path:
    cutoff = cutoff.replace(day=monthrange(cutoff.year, cutoff.month)[1])
    prior = load_manifest(base) if base else None
    if prior and (prior["codes"] != sorted(codes) or cutoff < date.fromisoformat(prior["cutoff"])):
        raise ValueError("Base incompatível com seleção SGS")
    previous = {(e["code"], e["year"]): e for e in prior["chunks"]} if prior else {}
    jobs = [(code, year) for code in sorted(set(codes))
            for year in range(max(SERIES[code][0], start_year or 0), cutoff.year + 1)]
    if not jobs or len(codes) != len(set(codes)) or overlap_years < 0:
        raise ValueError("Seleção de séries ou sobreposição inválida")
    if prior and not previous.keys() <= set(jobs):
        raise ValueError("A seleção descartaria janelas da base")
    revision_start = date.fromisoformat(prior["cutoff"]).year - max(overlap_years, 1) + 1 if prior else 0

    def read(job: tuple[int, int]) -> tuple[dict, list]:
        code, year = job
        end = min(cutoff, date(year, 12, 31))
        start = date(year, 1, 1)
        url = (API.format(code=code) + "?formato=json"
               f"&dataInicial={start:%d/%m/%Y}&dataFinal={end:%d/%m/%Y}")
        old = previous.get(job)
        old_rows = read_chunk(root, old) if old else {}
        if old and year < revision_start:
            return old, []
        receipt = root / "bronze" / "receipts" / str(code) / f"{end.isoformat()}.json"
        # Backfill interrompido pode reutilizar a resposta já validada. Atualizações consultam novamente.
        if not prior and receipt.is_file():
            entry = json.loads(receipt.read_bytes())
            if entry["code"] != code or entry["end"] != end.isoformat() or entry["url"] != url:
                raise ValueError("Recibo incompatível")
            read_chunk(root, entry)
            return entry, []
        for attempt in range(3):
            query_url = url if attempt == 0 else url.replace(
                f"dataFinal={end:%d/%m/%Y}", f"dataFinal={end.replace(day=1):%d/%m/%Y}"
            )
            payload = request_month(query_url)
            fetched = datetime.now(UTC).isoformat()
            try:
                values = records(payload, start, end)
                break
            except (ValueError, TypeError) as exc:
                quarantine = root / "bronze" / "quarantine" / str(code) / str(year)
                write_once(quarantine / f"{digest(payload)}.body", payload)
                if attempt == 2:
                    raise ValueError(f"Resposta inválida: {code}/{year}") from exc
        checksum = digest(payload)
        relative = f"bronze/raw/{code}/{year}/{checksum}.json"
        if old and not values and old_rows:
            raise ValueError(f"Consulta vazia substituiria dados publicados: {code}/{year}")
        write_once(root / relative, payload)
        entry = {"code": code, "year": year, "end": end.isoformat(), "url": url, "response_url": query_url, "path": relative,
                 "sha256": checksum, "bytes": len(payload), "rows": len(values), "collected_at": fetched}
        if not prior:
            write_once(receipt, (json.dumps(entry, sort_keys=True) + "\n").encode())
        changed = [{"code": code, "month": key.isoformat(), "previous": old_rows[key],
                    "current": values.get(key), "removed": key not in values}
                   for key in sorted(old_rows) if key not in values or values[key] != old_rows[key]]
        LOG.info("%s/%s: %s observações, %s revisões", code, year, len(values), len(changed))
        if old and old["sha256"] == checksum and old["end"] == entry["end"]:
            return old, []
        return entry, changed

    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(read, jobs))
    chunks = [entry for entry, _ in results]
    if prior and chunks == prior["chunks"]:
        return base
    return save_manifest(root, "bronze", {"source": "sgs", "layer": "bronze", "version": 1,
                          "cutoff": cutoff.isoformat(), "codes": sorted(codes), "chunks": chunks,
                          "base_sha256": base.stem if base else None,
                          "revisions": [item for _, changed in results for item in changed]})


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("data/sgs"))
    parser.add_argument("--through", required=True, type=date.fromisoformat)
    parser.add_argument("--series", nargs="+", type=int, choices=SERIES, default=list(SERIES))
    parser.add_argument("--start-year", type=int)
    parser.add_argument("--base", type=Path)
    parser.add_argument("--overlap-years", type=int, default=2)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    print(collect(args.root, args.through, args.series, base=args.base,
                  overlap_years=args.overlap_years, start_year=args.start_year))


if __name__ == "__main__":
    main()
