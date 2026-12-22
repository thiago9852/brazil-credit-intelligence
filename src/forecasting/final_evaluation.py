"""Avaliação final autorizada, com configuração congelada e origens móveis."""
from datetime import UTC, datetime
from decimal import Decimal, localcontext
import hashlib
from importlib.metadata import version
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

import duckdb
import pandas as pd
import psutil
import pyarrow.parquet as pq

from src.forecasting.backtesting import canonical, evaluate
from src.forecasting.calendar import schedule
from src.forecasting.dataset import digest
from src.forecasting.metrics import summarize
from src.forecasting.model_selection import APPROVED, KEYS
from src.forecasting.models.baselines import naive, seasonal_naive
from src.forecasting.models.smoothing import fit
from src.forecasting.smoothing_experiment import load_verified, serial_predictions

SELECTION = "83131d266b3f727f52fbd6b516a201225032c5595bc6f439ee17faabe8c31b39"
CONTRACT_HASH = "0d23bc7c1c8a760ad535c8c5932fa9e2300e2ec9450bb8283c65a17ed6811fbf"
AUTHORIZATION = "Autorização formal da entrega 5.5 nesta conversa, 2026-12-03."


def preflight(root):
    output = root/"data/forecasting/v1"
    selection = output/"selection"/SELECTION
    path = selection/"seleção.json"
    if digest(path) != CONTRACT_HASH:
        raise ValueError("Contrato congelado divergente")
    manifest = load_verified(selection)
    contract = json.loads(path.read_bytes())
    identity = hashlib.sha256(canonical({k:v for k,v in contract.items() if k!="id"})).hexdigest()
    if identity != contract["id"] or identity != manifest["identity"]["selection"]:
        raise ValueError("Identidade da decisão divergente")
    if contract["model"] != "hw_mul" or contract["sources"] != json.loads(canonical(APPROVED)):
        raise ValueError("Seleção ou experimentos divergentes")
    protocol_path = root/"analytics/forecasting_protocol.v1.json"
    protocol = json.loads(protocol_path.read_bytes())
    if (digest(protocol_path)!=contract["protocol_sha256"] or
        any(contract[k]!=protocol[k] for k in ("development","horizons","final","cv","usage","unit","series"))
        or contract["reserved_calendar"]!=protocol["reserved"]):
        raise ValueError("Protocolo incompatível")
    if any(version(p)!=v for p,v in contract["dependencies"].items()):
        raise ValueError("Dependências incompatíveis")
    code = Path(__file__).parent
    for label,(identifier,checksum) in APPROVED.items():
        previous=output/identifier
        if digest(previous/"manifest.json")!=checksum:
            raise ValueError("Experimento anterior divergente")
        prior=load_verified(previous)["identity"]
        if prior["lineage"]!=contract["lineage"] or prior["protocol_sha256"]!=contract["protocol_sha256"]:
            raise ValueError("Linhagem experimental incompatível")
        if label=="5.1" and digest(code/"models/baselines.py")!=prior["implementation"]["models/baselines.py"]:
            raise ValueError("Implementação de baseline divergente")
    settings=contract["configuration"]
    expected={"components":["add",False,"mul"],"seasonal_period":12,"initialization":"estimated",
              "optimizer":"L-BFGS-B","scaling":"divide_by_last_training_value_and_multiply_back",
              "optimized":True,"use_brute":True,"remove_bias":False,"decimal_places":12,
              "convergence_failure":"invalid","minimum_train":120}
    if ({k:v for k,v in settings.items() if k!="implementation_sha256"}!=expected
        or digest(code/"models/smoothing.py")!=settings["implementation_sha256"]):
        raise ValueError("Implementação congelada incompatível")
    gold=root/"data/sgs/gold/v1"/protocol["snapshot"]
    raw=gold/"manifest.json"
    if digest(raw)!=protocol["manifest_sha256"] or digest(raw)!=contract["lineage"]["manifest_sha256"]:
        raise ValueError("Manifesto Gold divergente")
    stable=json.loads(raw.read_bytes())["stable"]
    if stable["snapshot_id"]!=protocol["snapshot"] or stable["identity"]["silver"]!=contract["lineage"]["silver_sha256"]:
        raise ValueError("Linhagem Gold divergente")
    for item in stable["products"].values():
        p=(gold/item["path"]).resolve(strict=True)
        if not p.is_relative_to(gold.resolve()) or digest(p)!=item["sha256"]:
            raise ValueError("Parquet Gold divergente")
    product=stable["products"][protocol["product"]]
    if product["sha256"]!=contract["lineage"]["parquet_sha256"]:
        raise ValueError("Parquet de alvo divergente")
    return contract,protocol,gold/product["path"]


def calendar_final(index, protocol):
    if (len(index)!=236 or index[223]!=pd.Period("2025-10","M")
        or index[-1]!=pd.Period(protocol["reserved"]["end"],"M")):
        raise ValueError("Calendário final incompatível")
    if not all(protocol["final"][k] for k in ("truncate_at_reserved_end","refit_each_origin","freeze_configuration")):
        raise ValueError("Política final incompatível")
    folds=schedule(index,protocol["development"]["count"],protocol["horizons"],
                   protocol["final"]["stride"],complete=False)
    if folds.groupby("h").size().to_dict()!={1:12,2:11,3:10} or not (
        folds.alvo.ge(pd.Period(protocol["reserved"]["start"],"M")) &
        folds.alvo.le(pd.Period(protocol["reserved"]["end"],"M"))).all():
        raise ValueError("Horizontes finais incompatíveis")
    return folds


def final_metrics(rows):
    metrics=summarize(rows).loc[lambda d:d.período.eq("total")].copy()
    return metrics


def compare(rows):
    results=[]
    model=rows.loc[rows.modelo.eq("hw_mul")]
    for name in ("naive","seasonal_naive"):
        ref=rows.loc[rows.modelo.eq(name)]
        joined=model.merge(ref,on=KEYS,validate="one_to_one",suffixes=("_modelo","_ref"))
        if len(joined)!=len(model) or len(joined)!=len(ref):
            raise ValueError("Alinhamento dos baselines incompatível")
        ok=joined.loc[joined.status_modelo.eq("ok")&joined.status_ref.eq("ok")]
        for horizon,g in [("todos",ok),*((h,ok.loc[ok.h.eq(h)]) for h in sorted(joined.h.unique()))]:
            diff=g.erro_absoluto_modelo-g.erro_absoluto_ref
            per_origin=diff.groupby(g.origem).sum()
            expected=len(joined) if horizon=="todos" else int(joined.h.eq(horizon).sum())
            total=sum(g.erro_absoluto_ref)
            with localcontext() as ctx:
                ctx.prec=76
                gain=100*(1-sum(g.erro_absoluto_modelo)/total) if len(g)==expected and total else None
            results.append({"referência":name,"h":horizon,"n":len(g),"esperado":expected,
                            "vitórias":int(per_origin.lt(0).sum()),"empates":int(per_origin.eq(0).sum()),
                            "derrotas":int(per_origin.gt(0).sum()),"redução_mae_ponderado_pct":gain,
                            "diferenças":[{**r,"diferença":v} for r,v in zip(
                                g[KEYS].to_dict("records"),diff,strict=True)]})
    return results


def run(root):
    started=perf_counter()
    contract,protocol,parquet=preflight(root)
    # A autorização desta entrega é aplicada somente após as verificações de preflight.
    dev,reserved=protocol["development"],protocol["reserved"]
    periods=pd.period_range(dev["start"],reserved["end"],freq="M")
    with duckdb.connect(config={"threads":"1","memory_limit":"256MB"}) as db:
        frame=db.execute("""
            select competence,value,unit,usage,point_in_time_eligible,prospective_eligible
            from read_parquet(?) where competence between ? and ? order by competence
        """,[str(parquet),periods[0].start_time.date(),periods[-1].start_time.date()]).to_arrow_table().to_pandas()
    if (not pd.DatetimeIndex(frame.competence).equals(periods.to_timestamp())
        or set(frame.unit)!={contract["unit"]} or set(frame.usage)!={contract["usage"]}
        or any(set(frame[k])!={False} for k in ("point_in_time_eligible","prospective_eligible"))
        or not all(isinstance(v,Decimal) and v.is_finite() and v>0 for v in frame.value)):
        raise ValueError("Dados do recorte final incompatíveis")
    series=pd.Series(frame.value.to_numpy(),index=periods)
    folds=calendar_final(series.index,protocol)
    code=Path(__file__).parent
    identity={"contract":1,"selection":SELECTION,"contract_sha256":CONTRACT_HASH,
              "protocol_sha256":contract["protocol_sha256"],"lineage":contract["lineage"],
              "dependencies":contract["dependencies"],"sources":APPROVED,
              "implementation":{p:digest(code/p) for p in ("final_evaluation.py","backtesting.py","metrics.py","calendar.py")}}
    identifier=hashlib.sha256(canonical(identity)).hexdigest()
    settings=contract["configuration"]
    diagnostics=[]
    def selected(train,horizons):
        diag={"origem":str(train.index[-1]),"modelo":contract["model"],"status":"execution_failure"}
        diagnostics.append(diag)
        return fit(train,horizons,settings["components"],settings,diag)

    models={"naive":naive,"seasonal_naive":lambda train,h:seasonal_naive(train,h,settings["seasonal_period"]),
            contract["model"]:selected}
    rows,timings=evaluate(series,folds,models,settings["seasonal_period"],identifier)
    if len(rows)!=99 or len(diagnostics)!=12 or not rows.groupby(["modelo","h"]).size().eq(
        rows.groupby(["modelo","h"]).size().index.get_level_values("h").map({1:12,2:11,3:10})).all():
        raise ValueError("Inventário final incompatível")
    fit_times=[{k:d.pop(k) for k in ("fit_seconds","forecast_seconds") if k in d} for d in diagnostics]
    metrics=final_metrics(rows)
    primary=metrics.loc[metrics.h.eq("todos")].set_index("modelo")
    paired=compare(rows)
    for entry in paired:
        ref=entry["referência"]
        if entry["h"]=="todos":
            a,b=primary.loc["hw_mul","escore_mae"],primary.loc[ref,"escore_mae"]
            entry["redução_escore_mae_pct"]=100*(1-a/b) if pd.notna(a) and pd.notna(b) and b else None
    converted=rows.assign(escala_mase=rows.escala_mase.map(lambda v:str(v) if v is not None else None))
    table=serial_predictions(converted)
    content={"metricas.json":metrics.to_dict("records"),"pareadas.json":paired,
             "diagnosticos.json":diagnostics,"configuracao.json":contract,"identidade.json":identity,
             "calendario.json":folds.to_dict("records")}
    parent=root/"data/forecasting/v1/final"
    parent.mkdir(parents=True,exist_ok=True)
    destination=parent/identifier
    with TemporaryDirectory(dir=parent) as tmp:
        stage=Path(tmp)/"artifact"
        stage.mkdir()
        file=stage/"previsoes.parquet"
        pq.write_table(table,file,compression="zstd",write_page_checksum=True)
        with pq.ParquetFile(file,page_checksum_verification=True) as reader:
            if not reader.read().equals(table): raise ValueError("Parquet gerado divergente")
        for name,value in content.items(): (stage/name).write_bytes(canonical(value))
        files={p.name:digest(p) for p in stage.iterdir()}
        (stage/"manifest.json").write_bytes(canonical({"id":identifier,"identity":identity,"files":files}))
        reused=destination.exists()
        if reused:
            if load_verified(destination)!=json.loads((stage/"manifest.json").read_bytes()):
                raise ValueError("Reexecução divergente, artefato original preservado")
        else:
            stage.rename(destination)
    report={"id":identifier,"utc":datetime.now(UTC).isoformat(),"authorization":AUTHORIZATION,
            "seconds":perf_counter()-started,"rss_mib":psutil.Process().memory_info().rss/2**20,
            "reused":reused,"failures":int(rows.status.ne("ok").sum()),"timings":timings,"fit_times":fit_times}
    reports=parent/"runs"
    reports.mkdir(exist_ok=True)
    with (reports/(hashlib.sha256(canonical(report)).hexdigest()+".json")).open("xb") as f:
        f.write(canonical(report))
    print(destination)
    print({k:v for k,v in report.items() if k not in {"timings","fit_times"}})


if __name__=="__main__":
    run(Path.cwd())
