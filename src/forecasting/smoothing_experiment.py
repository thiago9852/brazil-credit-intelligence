"""Run and compare the predeclared exponential smoothing experiment."""
import argparse
from datetime import UTC, datetime
from decimal import Decimal, localcontext
import hashlib
from importlib.metadata import version
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
import math

import pandas as pd
import psutil
import pyarrow as pa
import pyarrow.parquet as pq

from src.forecasting.backtesting import canonical, evaluate
from src.forecasting.calendar import schedule
from src.forecasting.dataset import digest, load
from src.forecasting.metrics import summarize
from src.forecasting.models.smoothing import fit


def load_verified(folder):
    manifest = json.loads((folder / "manifest.json").read_bytes())
    if manifest["id"] != folder.name or hashlib.sha256(canonical(manifest["identity"])).hexdigest() != folder.name:
        raise ValueError("Identidade experimental inválida")
    for name, expected in manifest["files"].items():
        if Path(name).name != name or digest(folder / name) != expected:
            raise ValueError("Artefato experimental divergente")
    return manifest


def comparison(current, baseline, metrics):
    keys = ["fold", "origem", "h", "alvo"]
    for name, group in pd.concat([current, baseline]).groupby("modelo"):
        check = group.set_index(keys)[["observado", "escala_mase"]].sort_index()
        if name == "naive":
            reference = check
        if check.index.has_duplicates:
            raise ValueError("Chave duplicada")
    for _, group in pd.concat([current, baseline]).groupby("modelo"):
        check = group.set_index(keys)[["observado", "escala_mase"]].sort_index()
        pd.testing.assert_frame_equal(reference, check)
    baseline_metrics = summarize(baseline.assign(escala_mase=baseline.escala_mase.map(Decimal))).set_index(["modelo", "período", "h"])
    metrics = metrics.copy()
    with localcontext() as ctx:
        ctx.prec = 76
        for baseline_name in ("naive", "seasonal_naive"):
            metrics[f"redução_vs_{baseline_name}_pct"] = [
                100 * (1 - row.mae / ref) if row.ranking_elegível and ref else None
                for row in metrics.itertuples()
                for ref in [baseline_metrics.loc[(baseline_name, row.período, row.h), "mae"]]
            ]
    return metrics


def serial_predictions(rows):
    data = rows.copy()
    for name in ("origem", "alvo", "treino_início", "treino_fim"):
        data[name] = data[name].astype(str)
    fields = {}
    for name in data:
        kind = {"observado": pa.decimal128(38,12), "previsto": pa.decimal128(38,12),
                "erro": pa.decimal128(38,12), "erro_absoluto": pa.decimal128(38,12),
                "erro_quadrático": pa.decimal256(76,24)}.get(name)
        fields[name] = pa.array(data[name], type=kind)
    return pa.table(fields)


def run(root, smoke=False):
    start = perf_counter()
    protocol_path = root / "analytics/forecasting_protocol.v1.json"
    config_path = root / "analytics/exponential_smoothing.v1.json"
    protocol = json.loads(protocol_path.read_bytes())
    cfg = json.loads(config_path.read_bytes())
    series, lineage = load(root, protocol)
    cv = protocol["cv"]
    folds = schedule(series.index, cv["minimum_train"], protocol["horizons"], cv["stride"],
                     complete=cv["complete_horizons"])
    if (len(series), len(folds), folds.fold.nunique(), folds.alvo.nunique()) != (224,306,102,104):
        raise ValueError("Calendário aprovado divergente")
    if cfg["seasonal_period"] != protocol["seasonal_period"]:
        raise ValueError("Período sazonal incompatível")
    output = root / "data/forecasting/v1"
    baseline_folder = output / cfg["baseline"]
    base_manifest = load_verified(baseline_folder)
    p_hash = digest(protocol_path)
    if (base_manifest["identity"]["protocol_sha256"] != p_hash
        or base_manifest["identity"]["lineage"] != lineage):
        raise ValueError("Baseline incompatível")
    identity = {"contract": 1, "lineage": lineage, "protocol_sha256": p_hash,
                "configuration_sha256": digest(config_path), "baseline": cfg["baseline"],
                "baseline_manifest_sha256": digest(baseline_folder / "manifest.json"),
                "versions": {p:version(p) for p in ("statsmodels","scipy","numpy","pandas","duckdb","pyarrow")},
                "code": {p:digest(Path(__file__).parent / p) for p in
                         ("smoothing_experiment.py","models/smoothing.py","backtesting.py","metrics.py","calendar.py","dataset.py","validation.py")}}
    identifier = hashlib.sha256(canonical(identity)).hexdigest()
    if smoke:
        folds = folds.loc[folds.fold.isin([1, 51, 102])]
    diagnostics = []
    timings = []

    def model(name):
        def forecast(train, horizons):
            diagnostic = {"modelo":name,"origem":str(train.index[-1]),"status":"execution_failure"}
            diagnostics.append(diagnostic)
            return fit(train, horizons, cfg["models"][name], cfg, diagnostic)
        return forecast

    predictions, timings = evaluate(series, folds, {name:model(name) for name in cfg["models"]},
                                    cfg["seasonal_period"], identifier)
    counts = pd.DataFrame(diagnostics).groupby(["modelo","status"]).size()
    if smoke:
        print(counts.to_string())
        print(f"Smoke técnico: {len(diagnostics)} ajustes em {perf_counter()-start:.2f}s")
        return
    if len(diagnostics) != 612 or len(predictions) != 1836 or not predictions.groupby(["modelo","h"]).size().eq(102).all():
        raise ValueError("Inventário de ajustes ou previsões divergente")
    baseline = pq.read_table(baseline_folder / "previsoes.parquet").to_pandas()
    if len(baseline) != 612 or set(baseline.modelo) != {"naive","seasonal_naive"} or not baseline.status.eq("ok").all():
        raise ValueError("Cobertura dos baselines incompatível")
    for name in ("origem","alvo"):
        baseline[name] = pd.PeriodIndex(baseline[name],freq="M")
    current = predictions.copy()
    current["escala_mase"] = current.escala_mase.map(str)
    metrics = comparison(current, baseline, summarize(predictions))
    metrics["vitórias_vs_naive"] = None
    naive = baseline.loc[baseline.modelo.eq("naive")].groupby("origem").erro_absoluto.sum()
    for name, group in predictions.groupby("modelo"):
        if group.status.eq("ok").all():
            wins = group.groupby("origem").erro_absoluto.sum().lt(naive).sum()
            metrics.loc[metrics.modelo.eq(name) & metrics.h.eq("todos") &
                        metrics.período.eq("total"),"vitórias_vs_naive"] = int(wins)
    table = serial_predictions(current)
    duration = [{k:d.pop(k) for k in ("fit_seconds","forecast_seconds") if k in d} for d in diagnostics]
    destination = output / identifier
    with TemporaryDirectory(dir=output) as temp:
        stage = Path(temp) / "experiment"
        stage.mkdir()
        pq.write_table(table,stage/"previsoes.parquet",compression="zstd",write_page_checksum=True)
        with pq.ParquetFile(stage/"previsoes.parquet", page_checksum_verification=True) as check:
            if not check.read().equals(table):
                raise ValueError("Parquet experimental divergente")
        for name, value in (("metricas.json",metrics.to_dict("records")),("diagnosticos.json",diagnostics)):
            (stage/name).write_bytes(canonical(value))
        (stage/"protocolo.json").write_bytes(protocol_path.read_bytes())
        (stage/"configuracao.json").write_bytes(config_path.read_bytes())
        files = {p.name:digest(p) for p in stage.iterdir()}
        (stage/"manifest.json").write_bytes(canonical({"id":identifier,"identity":identity,"files":files}))
        if not destination.exists():
            stage.rename(destination)
            max_delta = 0.0
            reused = False
        else:
            old_manifest = load_verified(destination)
            old = pq.read_table(destination/"previsoes.parquet")
            old_diag = json.loads((destination/"diagnosticos.json").read_bytes())
            key_fields = ("modelo","origem","alvo","h","observado","status","tipo_falha","escala_mase")
            if old_manifest["identity"] != identity or not old.select(key_fields).equals(table.select(key_fields)):
                raise ValueError("Reexecução divergente em identidade ou alinhamento")
            if [(d["modelo"],d["origem"],d["status"],d.get("warnings")) for d in diagnostics] != [
                (d["modelo"],d["origem"],d["status"],d.get("warnings")) for d in old_diag
            ]:
                raise ValueError("Reexecução divergente em diagnósticos")
            deltas = []
            for a,b in zip(old["previsto"].to_pylist(),table["previsto"].to_pylist(),strict=True):
                if a is None and b is None:
                    continue
                if a is None or b is None or not math.isclose(a,b,rel_tol=cfg["rtol"],abs_tol=cfg["atol"]):
                    raise ValueError("Reexecução fora da tolerância")
                deltas.append(float(abs(a-b)))
            max_delta = max(deltas,default=0.0)
            reused = True
    report = {"id":identifier,"utc":datetime.now(UTC).isoformat(),"seconds":perf_counter()-start,
              "rss_mib":psutil.Process().memory_info().rss/2**20,"reused":reused,"max_delta":max_delta,
              "counts":[{"modelo":m,"status":s,"n":int(n)} for (m,s),n in counts.items()],
              "timings":[t | d for t,d in zip(timings,duration,strict=True)]}
    reports = output / "runs"
    reports.mkdir(exist_ok=True)
    with (reports / (hashlib.sha256(canonical(report)).hexdigest()+".json")).open("xb") as stream:
        stream.write(canonical(report))
    print(destination)
    print({k:v for k,v in report.items() if k!="timings"})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--smoke",action="store_true")
    run(Path.cwd(),parser.parse_args().smoke)
