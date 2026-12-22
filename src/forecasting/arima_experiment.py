"""Run and compare the predeclared ARIMA e SARIMA experiment."""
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
from src.forecasting.models.arima import fit
from src.forecasting.smoothing_experiment import load_verified, serial_predictions


def run(root, smoke=False):
    start = perf_counter()
    protocol_path = root / "analytics/forecasting_protocol.v1.json"
    config_path = root / "analytics/arima.v1.json"
    protocol = json.loads(protocol_path.read_bytes())
    cfg = json.loads(config_path.read_bytes())
    series, lineage = load(root, protocol)
    cv = protocol["cv"]
    folds = schedule(series.index, cv["minimum_train"], protocol["horizons"], cv["stride"],
                     complete=cv["complete_horizons"])
    if (len(series), len(folds), folds.fold.nunique(), folds.alvo.nunique()) != (224,306,102,104):
        raise ValueError("Calendário aprovado divergente")
    output = root / "data/forecasting/v1"
    baseline_folder = output / "07e93e4f926ef8f7bc0bca5e1caee41f3f7b7e8ea34bf2f90c1fb6d50ee76ffd"
    smoothing_folder = output / "4063ee899f6c3b2f3332f5e92abd23acc9e728f1563ee7a6db23221b105587ef"
    previous = load_verified(smoothing_folder)
    if (previous["identity"]["lineage"] != lineage or
        previous["identity"]["protocol_sha256"] != digest(protocol_path)):
        raise ValueError("Suavização incompatível")
    base_manifest = load_verified(baseline_folder)
    p_hash = digest(protocol_path)
    if (base_manifest["identity"]["protocol_sha256"] != p_hash
        or base_manifest["identity"]["lineage"] != lineage):
        raise ValueError("Baseline incompatível")
    identity = {"contract": 1, "lineage": lineage, "protocol_sha256": p_hash,
                "configuration_sha256": digest(config_path), "baseline": baseline_folder.name,
                "smoothing":smoothing_folder.name, "smoothing_manifest_sha256":digest(smoothing_folder/"manifest.json"),
                "baseline_manifest_sha256": digest(baseline_folder / "manifest.json"),
                "versions": {p:version(p) for p in ("statsmodels","scipy","numpy","pandas","duckdb","pyarrow")},
                "code": {p:digest(Path(__file__).parent / p) for p in
                         ("arima_experiment.py","models/arima.py","smoothing_experiment.py","backtesting.py","metrics.py","calendar.py","dataset.py","validation.py")}}
    identifier = hashlib.sha256(canonical(identity)).hexdigest()
    if smoke:
        folds = folds.loc[folds.fold.isin(cfg["smoke_folds"])]
    diagnostics = []
    timings = []

    def model(name):
        def forecast(train, horizons):
            diagnostic = {"modelo":name,"origem":str(train.index[-1]),"status":"execution_failure"}
            diagnostics.append(diagnostic)
            return fit(train, horizons, cfg["models"][name], cfg, diagnostic, residuals=len(train)-119 in cfg["smoke_folds"])
        return forecast

    predictions, timings = evaluate(series, folds, {name:model(name) for name in cfg["models"]},
                                    protocol["seasonal_period"], identifier)
    counts = pd.DataFrame(diagnostics).groupby(["modelo","status"]).size()
    if smoke:
        print(counts.to_string())
        print(f"Smoke técnico: {len(diagnostics)} ajustes em {perf_counter()-start:.2f}s")
        elapsed=perf_counter()-start
        estimate=elapsed*102/3
        rss=psutil.Process().memory_info().rss/2**20
        print(f"Estimativa integral {estimate:.1f}s; RSS final {rss:.1f} MiB")
        failures=pd.DataFrame(diagnostics).status.isin(["ok","warning"]).eq(False)
        if failures.groupby(pd.DataFrame(diagnostics).modelo).sum().ge(2).any() or estimate>cfg["max_estimated_seconds"] or rss>cfg["max_rss_mib"]:
            raise RuntimeError("Smoke bloqueou execução integral por repetição de falhas ou custo")
        return
    if len(diagnostics) != 816 or len(predictions) != 2448 or not predictions.groupby(["modelo","h"]).size().eq(102).all():
        raise ValueError("Inventário de ajustes ou previsões divergente")
    baseline = pq.read_table(baseline_folder / "previsoes.parquet").to_pandas()
    smoothing = pq.read_table(smoothing_folder / "previsoes.parquet").to_pandas()
    references = pd.concat([baseline, smoothing], ignore_index=True)
    status = {name:count for name,count in references.groupby("modelo").size().items()}
    if len(status)!=8 or any(n!=306 for n in status.values()) or not references.status.eq("ok").all():
        raise ValueError("Cobertura das referências incompatível")
    current = predictions.copy()
    for frame in (references,current):
        for name in ("origem","alvo"):
            frame[name] = frame[name].astype(str)
        frame["escala_mase"] = frame.escala_mase.map(str)
    keys = ["fold","origem","h","alvo"]
    expected = current.loc[current.modelo.eq("A01")].set_index(keys)[["observado","escala_mase"]].sort_index()
    for _,group in pd.concat([references,current]).groupby("modelo"):
        pd.testing.assert_frame_equal(expected,group.set_index(keys)[["observado","escala_mase"]].sort_index())
    references["escala_mase"] = references.escala_mase.map(Decimal)
    metrics = summarize(predictions)
    ref_metrics = summarize(references).set_index(["modelo","período","h"])
    for name in ("naive","seasonal_naive","hw_mul"):
        with localcontext() as ctx:
            ctx.prec=76
            metrics[f"redução_vs_{name}_pct"] = [
                100*(1-r.mae/v) if r.ranking_elegível and v else None
                for r in metrics.itertuples()
                for v in [ref_metrics.loc[(name,r.período,r.h),"mae"]]
            ]
        reference = references.loc[references.modelo.eq(name)].groupby("origem").erro_absoluto.sum()
        metrics[f"vitórias_vs_{name}"] = None
        for candidate,group in current.groupby("modelo"):
            if group.status.eq("ok").all():
                wins=group.groupby("origem").erro_absoluto.sum().lt(reference).sum()
                metrics.loc[metrics.modelo.eq(candidate)&metrics.h.eq("todos")&
                            metrics.período.eq("total"),f"vitórias_vs_{name}"] = int(wins)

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
