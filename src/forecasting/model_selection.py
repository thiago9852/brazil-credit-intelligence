"""Consolidação e seleção a partir de artefatos históricos, sem carregar o alvo Gold."""
from datetime import UTC, datetime
from decimal import Decimal, localcontext
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from itertools import permutations

import pandas as pd
import pyarrow.parquet as pq

from src.forecasting.backtesting import canonical
from src.forecasting.calendar import schedule
from src.forecasting.dataset import digest
from src.forecasting.metrics import summarize
from src.forecasting.smoothing_experiment import load_verified

APPROVED = {
    "5.1": ("07e93e4f926ef8f7bc0bca5e1caee41f3f7b7e8ea34bf2f90c1fb6d50ee76ffd", "6b0fc1cb2e453356b536bb230f80888747ed2c27007420181887ce04f77d79ae"),
    "5.2": ("4063ee899f6c3b2f3332f5e92abd23acc9e728f1563ee7a6db23221b105587ef", "419d2000c74102abf3ffa55e04ea76407f05c08ff7cfb6e36ad886e81336995d"),
    "5.3": ("a320bc0c1d5a6314219920a16b32d289bea4942a54325db97a7011a67642eb81", "e0ba30168a041f84ec3860b1547314d793180efdca4732a6f030309ff4caee7c"),
}
KEYS = ["fold","origem","h","alvo"]
DATES = ["origem","alvo","treino_início","treino_fim"]
ERRORS = ["previsto","erro","erro_absoluto","erro_quadrático"]
BASELINES = {"naive","seasonal_naive"}


def check_rows(rows, calendar, limit):
    if rows.duplicated(["modelo","origem","h"]).any() or set(rows.status)-{"ok","falha"}:
        raise ValueError("Duplicidade ou status inválido")
    if not rows.alvo.le(limit).all():
        raise ValueError("Alvo fora do desenvolvimento")
    for _, group in rows.groupby("modelo"):
        pd.testing.assert_frame_equal(group[calendar.columns].sort_values(KEYS).reset_index(drop=True),
                                      calendar.sort_values(KEYS).reset_index(drop=True), check_dtype=False)
    with localcontext() as ctx:
        ctx.prec = 76
        for row in rows.to_dict("records"):
            observed = row["observado"]
            if not isinstance(observed,Decimal) or not observed.is_finite() or observed <= 0:
                raise ValueError("Observado inválido")
            if row["status"]=="ok":
                v,e,a,q=(row[name] for name in ERRORS)
                if (any(not isinstance(x,Decimal) or not x.is_finite() for x in (v,e,a,q))
                    or (e,a,q)!=(observed-v,abs(e),e**2) or pd.notna(row["tipo_falha"])):
                    raise ValueError("Previsão ou identidade do erro inválida")
            elif any(pd.notna(row[k]) for k in ERRORS) or pd.isna(row["tipo_falha"]):
                raise ValueError("Falha incompatível com os valores registrados")


def paired(left,right):
    data = left.loc[left.status.eq("ok"),KEYS+["erro_absoluto"]].merge(
        right.loc[right.status.eq("ok"),KEYS+["erro_absoluto"]],on=KEYS,
        validate="one_to_one",suffixes=("_modelo","_ref"))
    data["diferença"] = data.erro_absoluto_modelo-data.erro_absoluto_ref
    records=[]
    for period,block in (("total",data),("antes de 2020",data.loc[data.origem.lt("2020-01")]),
                         ("a partir de 2020",data.loc[data.origem.ge("2020-01")])):
        for horizon,g in [("todos",block),*block.groupby("h")]:
            origin=g.groupby("origem").diferença.sum()
            assert not origin.empty
            records.append({"período":period,"h":horizon,"origens":len(origin),
                            "vitórias":int(origin.lt(0).sum()),"empates":int(origin.eq(0).sum()),
                            "derrotas":int(origin.gt(0).sum()),
                            "fração_vitórias":Decimal(int(origin.lt(0).sum()))/len(origin),
                            "redução_mae_pct":100*(1-sum(g.erro_absoluto_modelo)/sum(g.erro_absoluto_ref)),
                            "diferença_média":sum(g.diferença)/len(g)})
    return data,records


def choose(metrics,eligible,pairs,rule):
    total=metrics.loc[metrics.período.eq("total")&metrics.h.eq("todos")].set_index("modelo")
    if not BASELINES <= set(eligible):
        raise ValueError("Baselines precisam de cobertura integral")
    scores=total.escore_mae
    ref=min(sorted(BASELINES),key=lambda model:scores[model])
    if scores[ref]<=0:
        raise ValueError("Escore do baseline não permite redução relativa")
    sub=metrics.loc[metrics.período.ne("total")&metrics.h.eq("todos")].pivot(
        index="modelo",columns="período",values="escore_mae")
    threshold=Decimal(str(rule["tie_relative"]))
    wins=Decimal(str(rule["minimum_paired_win_share"]))
    checks=[]
    for name in sorted(set(eligible)-BASELINES):
        reduction=1-scores[name]/scores[ref]
        share=pairs[name,ref]["fração_vitórias"]
        stable=bool(sub.loc[name].le(sub.loc[ref]).all())
        checks.append({"modelo":name,"redução":reduction,"fração_vitórias":share,
                       "subperíodos_sem_piora":stable,"passou":reduction>threshold and share>wins and stable})
    finalists=[ref,*[row["modelo"] for row in checks if row["passou"]]]
    winner=min(finalists,key=lambda model:scores[model])
    near=[name for name in finalists if name!=winner and 1-scores[winner]/scores[name]<=threshold]
    if near:
        raise ValueError(f"Desempate requer decisão sobre a complexidade: {winner}, {near}")
    return winner,ref,checks


def run(root):
    started=perf_counter()
    protocol_path=root/"analytics/forecasting_protocol.v1.json"
    config=json.loads(protocol_path.read_bytes())
    protocol_hash=digest(protocol_path)
    if config["selection"]["primary"]!="mae_equal_horizon" or config["selection"]["fold_failures_allowed"]!=0:
        raise ValueError("Regra de seleção incompatível")
    dev=config["development"]
    calendar=schedule(pd.period_range(dev["start"],dev["end"],freq="M"),config["cv"]["minimum_train"],
                      config["horizons"],config["cv"]["stride"],complete=config["cv"]["complete_horizons"])
    calendar[DATES]=calendar[DATES].astype(str)
    output=root/"data/forecasting/v1"
    frames,manifests,settings,diagnostics={}, {}, {}, {}
    for name,(identifier,checksum) in APPROVED.items():
        folder=output/identifier
        if digest(folder/"manifest.json")!=checksum:
            raise ValueError("Manifesto oficial de experimento divergente")
        manifest=load_verified(folder)
        identity=manifest["identity"]
        if (identity["protocol_sha256"]!=protocol_hash or identity["lineage"]["snapshot"]!=config["snapshot"]
            or identity["lineage"]["manifest_sha256"]!=config["manifest_sha256"]
            or digest(folder/"protocolo.json")!=protocol_hash):
            raise ValueError("Protocolo ou Gold divergente")
        manifests[name]=manifest
        with pq.ParquetFile(folder/"previsoes.parquet",page_checksum_verification=True) as reader:
            rows=reader.read().to_pandas()
        if set(rows.experimento)!={identifier}: raise ValueError("Experimento da previsão divergente")
        check_rows(rows,calendar,dev["end"])
        if name!="5.1":
            cfg=folder/"configuracao.json"
            if digest(cfg)!=identity["configuration_sha256"]:
                raise ValueError("Configuração original divergente")
            settings[name]=json.loads(cfg.read_bytes())
            diag=pd.DataFrame(json.loads((folder/"diagnosticos.json").read_bytes()))
            if set(settings[name]["models"])!=set(rows.modelo) or diag.duplicated(["modelo","origem"]).any():
                raise ValueError("Diagnósticos ou modelos incompatíveis")
            attempts=rows.groupby(["modelo","origem"]).status.first().rename("previsão")
            aligned=diag.set_index(["modelo","origem"]).join(attempts,how="outer")
            if (len(aligned)!=len(attempts) or aligned.status.isna().any() or aligned["previsão"].isna().any()
                or not aligned.status.isin(["ok","warning"]).eq(aligned["previsão"].eq("ok")).all()):
                raise ValueError("Status de ajuste incompatível")
            diagnostics[name]=diag
        frames[name]=rows.assign(entrega=name)
    if set(frames["5.1"].modelo)!=BASELINES:
        raise ValueError("Baselines incompatíveis")
    lineage=manifests["5.1"]["identity"]["lineage"]
    if any(m["identity"]["lineage"]!=lineage for m in manifests.values()):
        raise ValueError("Linhagem divergente")
    gold=root/"data/sgs/gold/v1"/config["snapshot"]
    if digest(gold/"manifest.json")!=config["manifest_sha256"]:
        raise ValueError("Manifesto Gold divergente")
    product=json.loads((gold/"manifest.json").read_bytes())["stable"]["products"][config["product"]]
    if product["sha256"]!=lineage["parquet_sha256"] or digest(gold/product["path"])!=product["sha256"]:
        raise ValueError("Parquet Gold divergente")
    rows=pd.concat(frames.values(),ignore_index=True)
    check_rows(rows,calendar,dev["end"])
    match=rows.loc[rows.modelo.eq("naive")].set_index(KEYS)[["observado","escala_mase"]].sort_index()
    for _,group in rows.groupby("modelo"):
        pd.testing.assert_frame_equal(match,group.set_index(KEYS)[["observado","escala_mase"]].sort_index())
    rows["escala_mase"]=rows.escala_mase.map(Decimal)
    if not all(x.is_finite() and x>0 for x in rows.escala_mase):
        raise ValueError("Escala MASE inválida")
    metrics=summarize(rows)
    eligible=[]
    inventory=[]
    for name,group in rows.groupby("modelo"):
        failed=int(group.status.ne("ok").sum())
        valid=group.loc[group.status.eq("ok")]
        admitted=(failed==0 and len(valid)==306 and valid.fold.nunique()==102 and
                  valid.groupby("h").size().to_dict()=={1:102,2:102,3:102})
        if admitted: eligible.append(name)
        delivery=group.entrega.iat[0]
        diag=diagnostics.get(delivery,pd.DataFrame())
        counts=diag.loc[diag.modelo.eq(name)].status.value_counts().to_dict() if not diag.empty else {"ok":102}
        inventory.append({"modelo":name,"entrega":delivery,"tentativas":102,"ajustes_válidos":valid.fold.nunique(),
                          "falhas":failed,"cobertura_pct":Decimal(len(valid))*100/306,
                          "diagnósticos":counts,"elegível":admitted,
                          "motivo":"cobertura integral e hashes verificados" if admitted else "cobertura incompleta por falha de ajuste"})
    if (rows.modelo.nunique(),len(rows),rows.status.eq("ok").sum(),len(eligible))!=(16,4896,4395,8):
        raise ValueError("Inventário consolidado diferente do aprovado")
    grouped={name:g for name,g in rows.groupby("modelo")}
    pairing={}
    paired_limits=[]
    differences=[]
    main=[]
    for name,ref in [*permutations(eligible,2),*((name,ref) for name in grouped if name not in eligible
                                                   for ref in ("naive","hw_mul"))]:
        diff, detail=paired(grouped[name],grouped[ref])
        if name in eligible:
            main.extend({"modelo":name,"referência":ref,**r} for r in detail)
            differences.extend(diff.assign(modelo=name,referência=ref).to_dict("records"))
            pairing[name,ref]=detail[0]
        else:
            paired_limits.extend({"modelo":name,"referência":ref,**r} for r in detail)
    winner,baseline,checks=choose(metrics,eligible,pairing,config["selection"])
    family="holt_winters" if winner.startswith("hw_") else "holt" if winner.startswith("holt") else winner
    config_selected=settings["5.2"]["models"].get(winner)
    selected_dependencies=manifests["5.2"]["identity"]["versions"]
    model_config={"components":config_selected,"seasonal_period":config["seasonal_period"],
                  "initialization":settings["5.2"]["initialization"],"optimizer":settings["5.2"]["optimizer"],
                  "scaling":"divide_by_last_training_value_and_multiply_back",
                  "optimized":True,"use_brute":True,"remove_bias":False,"decimal_places":12,
                  "convergence_failure":"invalid","minimum_train":config["cv"]["minimum_train"],
                  "implementation_sha256":manifests["5.2"]["identity"]["code"]["models/smoothing.py"]}
    if winner in BASELINES:
        source=manifests["5.1"]["identity"]
        selected_dependencies=source["dependencies"]
        model_config={"seasonal_period":config["seasonal_period"],"scaling":"none",
                      "implementation_sha256":source["implementation"]["models/baselines.py"]}
    contract={"contract":1,"model":winner,"family":family,"lineage":lineage,"series":config["series"],
              "unit":config["unit"],"usage":config["usage"],"protocol_sha256":protocol_hash,
              "sources":APPROVED,"dependencies":selected_dependencies,
              "configuration":model_config,"development":dev,"cv":config["cv"],
              "selection":{"reference":baseline,"rule":config["selection"],"checks":checks},
              "development_metrics":metrics.loc[metrics.modelo.eq(winner)].to_dict("records"),
              "reserved_calendar":config["reserved"],"final":config["final"],"horizons":config["horizons"],
              "restrictions":{"prospective":False,"point_in_time":False,"multivariate":False,"final_executed":False}}
    contract["id"]=hashlib.sha256(canonical(contract)).hexdigest()
    primary=metrics.loc[metrics.modelo.isin(eligible)].to_dict("records")
    for item in primary:
        for ref in sorted(BASELINES):
            item[f"redução_vs_{ref}_pct"] = (Decimal(0) if item["modelo"]==ref else next(
                r["redução_mae_pct"] for r in main if (r["modelo"],r["referência"],r["período"],r["h"]) ==
                (item["modelo"],ref,item["período"],item["h"])))
    ranking=sorted([r for r in primary if r["período"]=="total" and r["h"]=="todos"],key=lambda r:r["escore_mae"])
    history=[]
    for path in sorted((output/"runs").glob("*.json")):
        report=json.loads(path.read_bytes())
        if report["id"] not in {v[0] for v in APPROVED.values()}:
            continue
        for model,g in pd.DataFrame(report["timings"]).groupby("modelo"):
            history.append({"id":report["id"],"modelo":model,"segundos":g.segundos.sum(),
                            "relatório":path.name})
    content={"inventario.json":inventory,"ranking.json":ranking,"metricas_elegiveis.json":primary,
             "pareadas.json":main,"diferenças.json":differences,
             "inelegiveis.json":{"metricas":metrics.loc[~metrics.modelo.isin(eligible)].to_dict("records"),
                                  "pareadas":paired_limits},
             "seleção.json":contract}
    hashes={name:hashlib.sha256(canonical(value)).hexdigest() for name,value in content.items()}
    identity={"contract":1,"selection":contract["id"],"inputs":APPROVED,"files":hashes,
              "code":digest(Path(__file__))}
    identifier=hashlib.sha256(canonical(identity)).hexdigest()
    parent=output/"selection"
    parent.mkdir(parents=True,exist_ok=True)
    destination=parent/identifier
    with TemporaryDirectory(dir=parent) as tmp:
        stage=Path(tmp)/"artifact"
        stage.mkdir()
        for name,value in content.items(): (stage/name).write_bytes(canonical(value))
        (stage/"manifest.json").write_bytes(canonical({"id":identifier,"identity":identity,"files":hashes}))
        if destination.exists():
            if load_verified(destination)!=json.loads((stage/"manifest.json").read_bytes()):
                raise ValueError("Seleção existente divergente")
        else:
            stage.rename(destination)
    reports=parent/"runs"
    reports.mkdir(exist_ok=True)
    report={"id":identifier,"selected":winner,"sha256":hashes["seleção.json"],"utc":datetime.now(UTC).isoformat(),
            "seconds":perf_counter()-started,"costs":history}
    with (reports/(hashlib.sha256(canonical(report)).hexdigest()+".json")).open("xb") as stream:
        stream.write(canonical(report))
    print(destination)
    print({k:v for k,v in report.items() if k!="costs"})
    return destination


if __name__=="__main__":
    run(Path.cwd())
