"""Atualiza os recortes públicos SCR e SGS em armazenamento local versionado."""

import argparse
from calendar import monthrange
from datetime import date
import hashlib
import json
import logging
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

import duckdb
import requests

from src.analytics import gold, sgs_gold
from src.analytics.build import exclusive
from src.ingestion import bronze, sgs
from src.ingestion.manifest import manifest_entries
from src.ingestion.scr import write_once
from src.orchestration.local import resolve_gold
from src.orchestration.selection import select_incremental
from src.transformation import sgs as sgs_silver, silver
from src.validation.scr import months

PROFILE = "bci-public-local-v1"
CHECKOUT = Path(__file__).resolve().parents[2]
SGS_CODE = 20539


def period(value: str) -> date:
    parsed = date.fromisoformat(f"{value}-01")
    if parsed.strftime("%Y-%m") != value:
        raise ValueError("Informe a competência no formato AAAA-MM")
    return parsed


def competence(value: date) -> int:
    return value.year * 100 + value.month


def prepare_root(root: Path) -> None:
    marker = root / ".bci-public"
    if marker.is_file() and marker.read_text(encoding="utf-8") == PROFILE:
        return
    if any(path.name != "refresh.lock" for path in root.iterdir()):
        raise ValueError("Use uma raiz vazia ou já inicializada por este perfil")
    write_once(marker, PROFILE.encode())


def previous_manifest(root: Path, source: str, current: dict) -> Path | None:
    if not current:
        return None
    directory = (root / source).resolve()
    path = (root / current[source]["bronze"]).resolve(strict=True)
    if not directory.is_relative_to(root) or not path.is_relative_to(directory):
        raise ValueError("Manifesto anterior fora da raiz da fonte")
    return path


def materialize(source: str, root: Path, bronze_path: Path, silver_path: Path) -> dict:
    directory = root / source
    selection = select_incremental(source, directory, bronze_path, silver_path)
    snapshot = "public_local"
    if source == "scr":
        identity = gold.identity(snapshot, selection)
        warehouse = f"warehouse/{snapshot}/credit.duckdb"
        table = "fct_credit_monthly"
    else:
        identity = sgs_gold.fingerprint(selection)
        warehouse = "warehouse/sgs.duckdb"
        table = "fct_sgs_monthly"
    key = hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
    state = directory / "analytics" / key
    result = resolve_gold(source, directory, state, snapshot, None, selection=selection)
    database = state / warehouse
    with duckdb.connect(str(database), read_only=True) as connection:
        rows = connection.execute(f"select count(*) from analytics.{table}").fetchone()[0]
    return {
        "bronze": bronze_path.relative_to(root).as_posix(),
        "silver": silver_path.relative_to(root).as_posix(),
        "gold": Path(result["snapshot_path"]).relative_to(root).as_posix(),
        "snapshot_id": result["snapshot_id"],
        "warehouse": database.relative_to(root).as_posix(),
        "rows": rows,
    }


def refresh(root: Path, start: date, through: date) -> dict:
    root = root.resolve()
    protected = [CHECKOUT]
    if official := os.environ.get("BCI_OFFICIAL_DATA"):
        protected.append(Path(official).resolve())
    if any(root.is_relative_to(path) or path.is_relative_to(root) for path in protected):
        raise ValueError("Escolha uma raiz de dados separada do código e dos artefatos oficiais")
    if through >= date.today().replace(day=1) or through < start:
        raise ValueError("Selecione um intervalo de competências encerradas")
    root.mkdir(parents=True, exist_ok=True)
    pointer = root / "latest.json"
    with exclusive(root / "refresh"):
        prepare_root(root)
        current = json.loads(pointer.read_bytes()) if pointer.exists() else {}
        if current and (current["profile"] != PROFILE or period(current["start"]) != start):
            raise ValueError("A raiz pertence a outro perfil ou a outro início de série")
        previous = period(current["through"]) if current else start
        if through < previous:
            raise ValueError("A nova competência não pode retroceder")
        pending = months(competence(previous), competence(through))
        if len(pending) > 12:
            raise ValueError("Selecione até 12 competências por atualização")
        scr_base = previous_manifest(root, "scr", current)
        sgs_base = previous_manifest(root, "sgs", current)
        for name in ("scr", "sgs"):
            if (root / name).resolve() != root / name:
                raise ValueError("A fonte deve ficar dentro da raiz do perfil")
        scr = root / "scr"
        scr_input = bronze.ingest(
            scr, "incremental", pending[0], pending[-1],
            base=scr_base, refresh=True, reuse_unchanged=True,
        )
        expected = set(months(competence(start), competence(through)))
        if set(manifest_entries(scr_input.read_bytes())) != expected:
            raise ValueError("O SCR ainda não publicou todas as competências solicitadas")

        sgs_root = root / "sgs"
        sgs_input = sgs.collect(
            sgs_root, through.replace(day=monthrange(through.year, through.month)[1]),
            [SGS_CODE], base=sgs_base, start_year=start.year, overlap_years=1,
        )
        available = {
            competence(month)
            for entry in sgs.load_manifest(sgs_input)["chunks"]
            for month in sgs.read_chunk(sgs_root, entry)
        }
        if not expected <= available:
            raise ValueError("A série SGS 20539 ainda não cobre as competências solicitadas")

        scr_silver, _ = silver.transform(scr, scr_input)
        sgs_output = sgs_silver.transform(sgs_root, sgs_input)
        updated = {
            "profile": PROFILE,
            "start": start.strftime("%Y-%m"),
            "through": through.strftime("%Y-%m"),
            "scr": materialize("scr", root, scr_input, scr_silver),
            "sgs": materialize("sgs", root, sgs_input, sgs_output),
        }
        if updated == current:
            return {"status": "unchanged", **current}
        with NamedTemporaryFile(dir=root, delete=False) as stream:
            temporary = Path(stream.name)
            stream.write((json.dumps(updated, indent=2, sort_keys=True) + "\n").encode())
        try:
            os.replace(temporary, pointer)
        finally:
            temporary.unlink(missing_ok=True)
        return {"status": "updated", **updated}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--start", required=True)
    parser.add_argument("--through", required=True)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    try:
        result = refresh(args.root, period(args.start), period(args.through))
    except (ValueError, OSError, RuntimeError, requests.RequestException) as exc:
        logging.error("%s", exc)
        return 1
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
