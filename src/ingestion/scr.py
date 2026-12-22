"""Recupera e audita respostas originais do SCR em armazenamento local."""

import argparse
import hashlib
import json
import logging
import re
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any
from uuid import uuid4

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from src.storage.local import publish_file
from src.validation.scr import PAGE_LIMIT, InvalidResponse, audit_rows, months, parse_response, validate_coverage

ODATA = "https://olinda.bcb.gov.br/olinda/servico/scr_sub_regiao/versao/v1/odata"
LOG = logging.getLogger(__name__)


def write_once(path: Path, content: bytes) -> None:
    """Publica bytes completos sem substituir uma versão existente."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(content)
            stream.close()
            publish_file(temporary, path, hashlib.sha256(content).hexdigest())
        finally:
            temporary.unlink(missing_ok=True)


def request_month(url: str) -> bytes:
    retry = Retry(
        total=3,
        backoff_factor=1,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods={"GET"},
        respect_retry_after_header=False,
    )
    with requests.Session() as session:
        session.mount("https://", HTTPAdapter(max_retries=retry))
        response = session.get(url, timeout=(10, 30))
        response.raise_for_status()
        return response.content


def recover_month(
    root: Path, month: int, refresh: bool, offline: bool, *,
    pinned_sha256: str | None = None, strict: bool = False,
) -> dict[str, Any]:
    if pinned_sha256 is not None and not re.fullmatch(r"[0-9a-f]{64}", pinned_sha256):
        raise ValueError("SHA-256 fixado inválido")
    year, number = divmod(month, 100)
    directory = root / "bronze" / "scr" / f"year={year}" / f"month={number:02}"
    url = f"{ODATA}/scr_sub_regiao(DataBase={month})?$format=json&$top={PAGE_LIMIT}"
    known = ([directory / f"{pinned_sha256}.json"] if pinned_sha256 else
             sorted(directory.glob("*.json"), key=lambda item: (item.stat().st_mtime_ns, item.name)))
    from_cache = bool(known) and not refresh
    if from_cache:
        path = known[-1]
        content = path.read_bytes()
    else:
        if offline:
            raise ValueError(f"Competência {month} ausente no armazenamento local")
        content = request_month(url)
    checksum = hashlib.sha256(content).hexdigest()
    if from_cache and path.stem != checksum:
        raise ValueError(f"SHA-256 divergente para {path}")
    rows = parse_response(content, month)
    statistics = audit_rows(rows)
    if strict and (statistics["duplicate_keys"] or statistics["negatives"]
                   or set(statistics["missing"]) - {"RISCO"}):
        raise InvalidResponse(f"Falha crítica de qualidade em {month}: chaves, negativos ou campos obrigatórios")
    if not from_cache:
        path = directory / f"{checksum}.json"
        write_once(path, content)
    LOG.info("%s %s, %s linhas, SHA-256 %s", month, "local" if from_cache else "API", len(rows), checksum)
    return {
        "url": url,
        "path": path.relative_to(root).as_posix(),
        "sha256": checksum,
        "bytes": len(content),
        "source": "cache" if from_cache else "api",
        "stored_at_utc": datetime.fromtimestamp(path.stat().st_mtime, UTC).isoformat(),
        **statistics,
    }


def encode_decimal(value: Any) -> str:
    if isinstance(value, Decimal):
        return str(value)
    raise TypeError(f"Tipo não serializável: {type(value).__name__}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=int, default=202001, help="Competência inicial AAAAMM")
    parser.add_argument("--end", type=int, default=202608, help="Competência final AAAAMM")
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--workers", type=int, choices=range(1, 5), default=4)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--refresh", action="store_true", help="Consultar a API e preservar revisões")
    modes.add_argument("--offline", action="store_true", help="Auditar apenas os arquivos locais")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        expected = months(args.start, args.end)
    except ValueError as exc:
        parser.error(str(exc))
    started = datetime.now(UTC)
    results = {}
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = {
            pool.submit(recover_month, args.data_dir, month, args.refresh, args.offline): month
            for month in expected
        }
        for future in as_completed(futures):
            month = futures[future]
            try:
                results[month] = future.result()
            except (ValueError, OSError, requests.RequestException) as exc:
                LOG.error("%s: %s", month, exc)
    try:
        validate_coverage(results, expected)
    except ValueError as exc:
        LOG.error("%s", exc)
        return 1
    report = {
        "schema_version": 1,
        "started_at_utc": started.isoformat(),
        "finished_at_utc": datetime.now(UTC).isoformat(),
        "months": len(results),
        "rows": sum(item["rows"] for item in results.values()),
        "competencies": dict(sorted(results.items())),
    }
    name = f"scr-{started:%Y%m%dT%H%M%S}-{uuid4().hex[:8]}.json"
    path = args.data_dir / "reports" / name
    write_once(path, (json.dumps(report, default=encode_decimal, ensure_ascii=False, indent=2) + "\n").encode())
    LOG.info("%s competências, %s linhas, relatório %s", report["months"], report["rows"], path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
