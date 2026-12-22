"""Leitura local do alvo aprovado, exclusivamente no desenvolvimento."""
import hashlib
import json
from pathlib import Path

import duckdb
import pandas as pd

from src.forecasting.validation import validate_development


def digest(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def load(root: Path, config: dict) -> tuple[pd.Series, dict]:
    if (config["source"], config["series"], config["product"], config["frequency"]) != (
        "SGS", 20539, "mart_sgs_forecast_dataset", "MS",
    ):
        raise ValueError("Fonte incompatível com o protocolo")
    folder = (root / "data/sgs/gold/v1" / config["snapshot"]).resolve(strict=True)
    manifest_path = folder / "manifest.json"
    payload = manifest_path.read_bytes()
    if hashlib.sha256(payload).hexdigest() != config["manifest_sha256"]:
        raise ValueError("Manifesto Gold divergente")
    manifest = json.loads(payload)
    stable = manifest["stable"]
    identity = json.dumps(stable["identity"], ensure_ascii=False, sort_keys=True, indent=2).encode() + b"\n"
    if stable["snapshot_id"] != config["snapshot"] or hashlib.sha256(identity).hexdigest() != config["snapshot"]:
        raise ValueError("Identidade Gold divergente")
    for item in stable["products"].values():
        artifact = (folder / item["path"]).resolve(strict=True)
        if not artifact.is_relative_to(folder) or digest(artifact) != item["sha256"]:
            raise ValueError("Integridade do Parquet Gold inválida")
    item = stable["products"][config["product"]]
    development, reserved = config["development"], config["reserved"]
    start, end = (pd.Period(development[k], freq="M").start_time.date() for k in ("start", "end"))
    with duckdb.connect(config={"threads": "1", "memory_limit": "256MB"}) as db:
        file = str(folder / item["path"])
        dates = db.execute("select competence from read_parquet(?) order by competence", [file]).fetchall()
        expected = pd.period_range(development["start"], reserved["end"], freq="M")
        actual = pd.DatetimeIndex([r[0] for r in dates])
        if not actual.equals(expected.to_timestamp()) or len(dates) != development["count"] + reserved["count"]:
            raise ValueError("Calendário Gold incompatível")
        frame = db.execute("""
            select competence, value, unit, usage, point_in_time_eligible, prospective_eligible
            from read_parquet(?) where competence between ? and ? order by competence
        """, [file, start, end]).fetch_arrow_table().to_pandas()
    series = validate_development(frame, config)
    return series, {"snapshot": config["snapshot"], "manifest_sha256": config["manifest_sha256"],
                    "parquet_sha256": item["sha256"], "silver_sha256": stable["identity"]["silver"]}
