"""Executa o backtest aprovado e publica artefatos locais por identidade."""
import argparse
from decimal import Decimal, localcontext
import hashlib
from importlib.metadata import version
import json
from pathlib import Path
import platform
from tempfile import TemporaryDirectory
from time import perf_counter
from datetime import UTC, datetime

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from src.forecasting.calendar import schedule
from src.forecasting.dataset import digest, load
from src.forecasting.metrics import mase_scale, summarize
from src.forecasting.models.baselines import naive, seasonal_naive


def evaluate(series: pd.Series, folds: pd.DataFrame, models: dict, period: int, identifier: str):
    predictions, timings = [], []
    if folds.duplicated(["origem", "h"]).any():
        raise ValueError("Origem e horizonte duplicados")
    for _, group in folds.groupby("fold", sort=True):
        origin = group.origem.iloc[0]
        train = series.loc[:origin]
        if (train.empty or train.index[-1] != origin or not group.origem.eq(origin).all()
            or not group.treino_fim.eq(origin).all() or not group.n_treino.eq(len(train)).all()
            or not group.treino_início.eq(train.index[0]).all()
            or not (group.alvo == origin + group.h).all() or not group.h.gt(0).all()
            or not group.alvo.isin(series.index).all()):
            raise ValueError("Fold incompatível com o treinamento")
        scale = mase_scale(train, period)
        horizons = group.h.tolist()
        for name, model in models.items():
            started = perf_counter()
            failure = None
            try:
                estimates = model(train.copy(), horizons)
                if set(estimates) != set(horizons) or any(
                    not isinstance(x, Decimal) or not x.is_finite() for x in estimates.values()
                ):
                    raise ValueError("Previsões incompletas ou inválidas")
            except Exception as exc:
                failure = type(exc).__name__
                estimates = {}
            timings.append({"modelo": name, "fold": int(group.fold.iloc[0]),
                            "segundos": perf_counter() - started})
            for row in group.to_dict("records"):
                actual = series.loc[row["alvo"]]
                prediction = estimates.get(row["h"])
                with localcontext() as ctx:
                    ctx.prec = 76
                    error = actual - prediction if prediction is not None else None
                    predictions.append({"experimento": identifier, "modelo": name, **row,
                                        "observado": actual, "previsto": prediction, "erro": error,
                                        "erro_absoluto": abs(error) if error is not None else None,
                                        "erro_quadrático": error**2 if error is not None else None,
                                        "escala_mase": scale, "status": "ok" if failure is None else "falha",
                                        "tipo_falha": failure})
    result = pd.DataFrame(predictions)
    if result.duplicated(["modelo", "origem", "h"]).any():
        raise ValueError("Previsões duplicadas")
    return result, timings


def canonical(value) -> bytes:
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2, default=str) + "\n").encode()


def run(root: Path, output: Path) -> tuple[Path, pd.DataFrame, pd.DataFrame, dict]:
    started = perf_counter()
    config_path = root / "analytics/forecasting_protocol.v1.json"
    config_bytes = config_path.read_bytes()
    config = json.loads(config_bytes)
    if config["version"] != 1:
        raise ValueError("Versão de protocolo incompatível")
    series, lineage = load(root, config)
    cv = config["cv"]
    folds = schedule(series.index, cv["minimum_train"], config["horizons"], cv["stride"],
                     complete=cv["complete_horizons"])
    if (len(series), folds.fold.nunique(), len(folds), folds.alvo.nunique()) != (224, 102, 306, 104):
        raise ValueError("Inventário temporal incompatível com a entrega 5.1")
    source_dir = Path(__file__).parent
    implementation = ["backtesting.py", "calendar.py", "dataset.py", "validation.py", "metrics.py", "models/baselines.py"]
    identity = {"contract": 1, "lineage": lineage, "protocol_sha256": hashlib.sha256(config_bytes).hexdigest(),
                "models": ["naive", "seasonal_naive"], "python": platform.python_version(),
                "dependencies": {pkg: version(pkg) for pkg in ("pandas", "numpy", "duckdb", "pyarrow")},
                "implementation": {name: digest(source_dir / name) for name in implementation}}
    identifier = hashlib.sha256(canonical(identity)).hexdigest()
    def seasonal(train, horizons):
        return seasonal_naive(train, horizons, config["seasonal_period"])

    predictions, timings = evaluate(series, folds, {"naive": naive, "seasonal_naive": seasonal},
                                    config["seasonal_period"], identifier)
    if len(predictions) != 612 or not predictions.groupby(["modelo", "h"]).size().eq(102).all():
        raise ValueError("Inventário de previsões divergente")
    metrics = summarize(predictions)
    serial = predictions.assign(**{name: predictions[name].astype(str)
                                   for name in ("origem", "alvo", "treino_início", "treino_fim")})
    exact_fields = {name: pa.decimal128(38, 12) for name in ("observado", "previsto", "erro", "erro_absoluto")}
    exact_fields["erro_quadrático"] = pa.decimal256(76, 24)
    exact_fields["escala_mase"] = pa.string()
    serial["escala_mase"] = serial.escala_mase.map(lambda x: None if x is None else str(x))
    table = pa.Table.from_pandas(serial, preserve_index=False)
    for name, kind in exact_fields.items():
        table = table.set_column(table.schema.get_field_index(name), name, pa.array(serial[name], type=kind))
    output.mkdir(parents=True, exist_ok=True)
    destination = output / identifier
    with TemporaryDirectory(dir=output) as tmp:
        stage = Path(tmp) / "experiment"
        stage.mkdir()
        parquet = stage / "previsoes.parquet"
        pq.write_table(table, parquet, compression="zstd", write_page_checksum=True)
        with pq.ParquetFile(parquet, page_checksum_verification=True) as reader:
            if not reader.read().equals(table):
                raise ValueError("Parquet experimental divergente")
        (stage / "metricas.json").write_bytes(canonical(metrics.to_dict("records")))
        (stage / "protocolo.json").write_bytes(config_bytes)
        inventory = {p.name: digest(p) for p in stage.iterdir()}
        (stage / "manifest.json").write_bytes(canonical({"id": identifier, "identity": identity, "files": inventory}))
        if not destination.exists():
            try:
                stage.rename(destination)
            except FileExistsError:
                pass
        if stage.exists():
            if ({p.name for p in destination.iterdir()} != set(inventory) | {"manifest.json"}
                or any(digest(destination / p.name) != digest(p) for p in stage.iterdir())):
                raise ValueError("Experimento existente com conteúdo divergente")
    report = {"id": identifier, "utc": datetime.now(UTC).isoformat(), "seconds": perf_counter()-started,
              "timings": timings, "failures": int(predictions.status.ne("ok").sum())}
    reports = output / "runs"
    reports.mkdir(exist_ok=True)
    name = hashlib.sha256(canonical(report)).hexdigest()
    with (reports / f"{name}.json").open("xb") as stream:
        stream.write(canonical(report))
    return destination, predictions, metrics, report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path.cwd())
    args = parser.parse_args()
    path, _, metrics, report = run(args.root, args.root / "data/forecasting/v1")
    print(path)
    print(metrics.loc[metrics.período.eq("total"), ["modelo", "h", "mae", "rmse", "mase"]].to_string(index=False))
    print(f"{report['seconds']:.3f} s")
    raise SystemExit(int(report["failures"] > 0))
