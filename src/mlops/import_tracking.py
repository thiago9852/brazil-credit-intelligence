"""Importa os experimentos históricos oficiais no Tracking Server local."""
import hashlib
from decimal import Decimal
import json
from pathlib import Path
import re
import sqlite3
from time import time
from urllib.parse import quote

import pandas as pd
import pyarrow.parquet as pq
import requests

from src.analytics.sanitize import review
from src.forecasting.backtesting import canonical
from src.forecasting.dataset import digest
from src.forecasting.final_evaluation import CONTRACT_HASH, SELECTION
from src.forecasting.model_selection import APPROVED
from src.forecasting.smoothing_experiment import load_verified

FINAL = "129fa600eaa74d338a7393e6223d4746e89702f7a276a3c3417a2b8c0ce50ea7"
FINAL_PARQUET = "71d6a81406dfaeba0c3aa4251dd568896f922a18de563e829ba1369c2f5d4ee3"


def metrics_for(rows, eligible):
    result = {}
    for row in rows:
        if row["período"] != "total":
            continue
        suffix = "" if row["h"] == "todos" else f"_h{row['h']}"
        for key, name in {"mae":"mae_grouped", "escore_mae":"mae_primary", "rmse":"rmse",
                          "mase":"mase", "viés":"bias"}.items():
            value = row[key]
            if value is not None:
                result[("" if eligible else "diagnostic_")+name+suffix] = float(value)
        for key, value in row.items():
            if key.startswith("redução_vs_") and value is not None and eligible:
                result[key.replace("redução", "reduction")+suffix] = float(value)
        if not suffix:
            result.update(valid_predictions=row["n"], failed_predictions=row["falhas"],
                          mase_count=row["n_mase"], coverage=row["n"]/(row["n"]+row["falhas"]))
    return result


def audit_artifact(name, body):
    if name.endswith(".json"):
        review(body)
        return
    if name != "previsoes.parquet":
        raise ValueError("Tipo de artefato não autorizado")
    import pyarrow as pa
    with pq.ParquetFile(pa.BufferReader(body), page_checksum_verification=True) as reader:
        for row in reader.read().to_pylist():
            review(canonical({key: value for key,value in row.items() if isinstance(value,str)}))


def same_metric(original, computed):
    if pd.isna(original) or pd.isna(computed):
        return bool(pd.isna(original) and pd.isna(computed))
    a,b=Decimal(str(original)),Decimal(str(computed))
    return abs(a-b)<=max(Decimal(1),abs(b))*Decimal("1e-25")


def prepare(root):
    base = root/"data/forecasting/v1"
    protocol_path = root/"analytics/forecasting_protocol.v1.json"
    protocol = json.loads(protocol_path.read_bytes())
    gold = root/"data/sgs/gold/v1"/protocol["snapshot"]
    gold_manifest = gold/"manifest.json"
    if digest(gold_manifest)!=protocol["manifest_sha256"]:
        raise ValueError("Manifesto Gold divergente")
    for item in json.loads(gold_manifest.read_bytes())["stable"]["products"].values():
        path=(gold/item["path"]).resolve(strict=True)
        if not path.is_relative_to(gold.resolve()) or digest(path)!=item["sha256"]:
            raise ValueError("Parquet Gold divergente")
    stages={key:base/identifier for key,(identifier,_) in APPROVED.items()}
    stages["selection"]=base/"selection"/SELECTION
    stages["final-evaluation"]=base/"final"/FINAL
    for stage, (_, checksum) in APPROVED.items():
        if digest(stages[stage]/"manifest.json")!=checksum:
            raise ValueError("Manifesto de desenvolvimento divergente")
    if (digest(stages["selection"]/"seleção.json")!=CONTRACT_HASH
        or digest(stages["final-evaluation"]/"previsoes.parquet")!=FINAL_PARQUET):
        raise ValueError("Contrato ou avaliação final divergente")
    manifests={stage:load_verified(folder) for stage,folder in stages.items()}
    sources=json.loads(canonical(APPROVED))
    lineage=manifests["5.1"]["identity"]["lineage"]
    if (lineage["snapshot"], lineage["manifest_sha256"])!=(protocol["snapshot"],protocol["manifest_sha256"]):
        raise ValueError("Linhagem Gold incompatível")
    for stage in (*APPROVED,"final-evaluation"):
        identity=manifests[stage]["identity"]
        if identity["lineage"]!=lineage or identity["protocol_sha256"]!=digest(protocol_path):
            raise ValueError("Linhagem ou protocolo incompatível")
    decision=json.loads((stages["selection"]/"seleção.json").read_bytes())
    if (decision["sources"]!=sources or decision["lineage"]!=lineage or decision["model"]!="hw_mul"
        or manifests["final-evaluation"]["identity"]["contract_sha256"]!=CONTRACT_HASH
        or manifests["final-evaluation"]["identity"]["selection"]!=SELECTION):
        raise ValueError("Seleção incompatível")
    plan=[]
    for stage,folder in stages.items():
        manifest=manifests[stage]
        files={name:(folder/name).read_bytes() for name in ["manifest.json",*manifest["files"]]}
        for name,body in files.items():
            audit_artifact(name,body)
        aliases={"diferenças.json":"diferencas.json","seleção.json":"selecao.json"}
        mapping={name:{"published_as":alias,"sha256":manifest["files"][name]}
                 for name,alias in aliases.items() if name in files}
        for name,entry in mapping.items():
            files[entry["published_as"]]=files.pop(name)
        if mapping:
            files["artifact-name-map.json"]=canonical(mapping)
        identity=manifest["identity"]
        kind="development" if stage in APPROVED else stage
        if stage=="selection":
            grouped=[("hw_mul",decision["development_metrics"])]
            config=decision
        else:
            config=json.loads(files["configuracao.json"]) if "configuracao.json" in files else {}
            frame=pd.DataFrame(json.loads(files["metricas.json"]))
            from src.forecasting.metrics import summarize
            predictions=pq.read_table(folder/"previsoes.parquet").to_pandas()
            recalculated=summarize(predictions.assign(escala_mase=predictions.escala_mase.map(Decimal)))
            keys=["modelo","período","h"]
            for entry in frame.to_dict("records"):
                sample=recalculated.loc[(recalculated[keys]==[entry[k] for k in keys]).all(axis=1)]
                if len(sample)!=1 or any(
                    not same_metric(entry[key],sample.iloc[0][key]) for key in
                    ("mae","rmse","mase","viés","escore_mae","n","falhas","n_mase")
                ):
                    raise ValueError(f"Métricas incompatíveis: {stage}/{entry['modelo']}/{entry['h']}")
            grouped=[(name,g.to_dict("records")) for name,g in frame.groupby("modelo")]
        diagnostics=json.loads(files.get("diagnosticos.json",b"[]"))
        original=None
        if stage!="selection":
            reports=[json.loads(p.read_bytes()) for p in sorted((folder.parent/"runs").glob("*.json"))]
            matching=[r for r in reports if r["id"]==manifest["id"] and not r.get("reused",False)]
            if matching:
                original=min(matching,key=lambda r:r["utc"])
                body=canonical(original)
                audit_artifact("relatorio-original.json",body)
                files["relatorio-original.json"]=body
        for position,(model,rows) in enumerate(grouped):
            eligible=all(row["falhas"]==0 for row in rows)
            components=config.get("models",{}).get(
                model,config.get("configuration",{}) if model=="hw_mul" else {})
            family=("baseline" if model in {"naive","seasonal_naive"} else
                    "sarima" if model.startswith("S0") else "arima" if model.startswith("A0")
                    else "exponential_smoothing")
            params={"model":model,"family":family,"configuration":json.dumps(components,ensure_ascii=False),
                    "seasonal_period":"12","optimizer":str(config.get("optimizer",decision["configuration"]["optimizer"] if model=="hw_mul" else "n/a")),
                    "initialization":str(config.get("initialization",decision["configuration"]["initialization"] if model=="hw_mul" else "n/a")),
                    "transformation":"normalized_by_last_training_balance" if family!="baseline" else "nominal_level"}
            if isinstance(components,list):
                fields=("regular_order","seasonal_order","deterministic") if family in {"arima","sarima"} else ("trend","damping","seasonality")
                params.update({key:json.dumps(value) for key,value in zip(fields,components,strict=True)})
            elif model=="hw_mul":
                params.update({key:json.dumps(value) for key,value in zip(
                    ("trend","damping","seasonality"),components["components"],strict=True)})
            tags={"project":"brazil-credit-intelligence","series":"20539","unit":"R$ milhões nominais",
                  "snapshot":protocol["snapshot"],"gold_manifest_sha256":protocol["manifest_sha256"],
                  "protocol_sha256":digest(protocol_path),"contract_sha256":CONTRACT_HASH,
                  "selection":SELECTION,"historical_experiment":manifest["id"],"evaluation_type":kind,
                  "window":"2025-11/2026-10" if kind=="final-evaluation" else "2007-03/2025-10",
                  "original_status":"complete" if eligible else "incomplete",
                  "eligible":str(eligible).lower(),"eligibility_reason":"complete_coverage" if eligible else "convergence_failures",
                  "usage":"retrospective_univariate_revised_only","point_in_time":"unverified",
                  "uniform_comparability":"unverified","prospective":"unauthorized",
                  "timestamp_meaning":"import_time","dependencies":json.dumps(identity.get("versions",identity.get("dependencies",decision["dependencies"])),sort_keys=True)}
            values=metrics_for(rows,eligible)
            if stage=="final-evaluation" and model=="hw_mul":
                for pair in json.loads(files["pareadas.json"]):
                    suffix="" if pair["h"]=="todos" else f"_h{pair['h']}"
                    for field, metric in (("redução_mae_ponderado_pct","reduction_grouped"),
                                          ("redução_escore_mae_pct","reduction_primary")):
                        if pair.get(field) is not None:
                            values[f"{metric}_vs_{pair['referência']}_pct{suffix}"]=float(pair[field])
            if original is not None:
                values["original_model_seconds"]=sum(t["segundos"] for t in original["timings"] if t["modelo"]==model)
                tags["original_report_utc"]=original["utc"]
                tags["original_report_sha256"]=hashlib.sha256(files["relatorio-original.json"]).hexdigest()
            local_diag=[r for r in diagnostics if r["modelo"]==model]
            if local_diag:
                values.update(valid_adjustments=sum(r["status"] in {"ok","warning"} for r in local_diag),
                              warning_adjustments=sum(bool(r.get("warnings")) for r in local_diag),
                              failed_adjustments=sum(r["status"] not in {"ok","warning"} for r in local_diag))
            key=hashlib.sha256(canonical({"import_contract":1,"stage":stage,"model":model,
                                        "manifest":digest(folder/"manifest.json")})).hexdigest()
            tags["import_key"]=key
            tags["artifact_bundle"]=manifest["id"]
            bundle=files if position==0 else {}
            plan.append({"experiment":"brazil-credit/"+kind,"model":model,"tags":tags,
                         "params":params,"metrics":values,"files":bundle,"owner":position==0})
    if len(plan)!=20 or sum(x["tags"]["eligible"]=="false" for x in plan)!=8:
        raise ValueError("Inventário de importação divergente")
    return plan


class Tracking:
    def __init__(self, uri="http://127.0.0.1:5000"):
        if uri!="http://127.0.0.1:5000":
            raise ValueError("Tracking deve usar o endpoint local autorizado")
        self.uri=uri
        self.session=requests.Session()
        self.session.trust_env=False

    def request(self, method, path, *, missing=False, **kwargs):
        response=self.session.request(method,self.uri+path,timeout=60,allow_redirects=False,**kwargs)
        if missing and response.status_code==404:
            return None
        response.raise_for_status()
        if not 200<=response.status_code<300:
            raise ValueError("Resposta inesperada do Tracking")
        return response

    def api(self, method, path, **kwargs):
        response=self.request(method,"/api/2.0/mlflow/"+path,**kwargs)
        return response.json() if response is not None else None

    def experiment(self,name):
        found=self.api("GET","experiments/get-by-name",params={"experiment_name":name},missing=True)
        if found is None:
            return self.api("POST","experiments/create",json={"name":name})["experiment_id"]
        return found["experiment"]["experiment_id"]

    def artifact(self, run, name, *, body=None):
        uri=run["info"]["artifact_uri"]
        if not re.fullmatch(r"mlflow-artifacts:/[0-9]+/[0-9a-f]+/artifacts",uri):
            raise ValueError("Raiz de artefatos fora do Tracking local")
        path="/api/2.0/mlflow-artifacts/artifacts/"+uri.split(":/",1)[1]+"/"+quote(name,safe="")
        if body is None:
            response=self.request("GET",path,missing=True)
            return response.content if response is not None else None
        self.request("PUT",path,data=body)

    def artifact_names(self, run):
        names=set()
        params={"run_id":run["info"]["run_id"]}
        while True:
            page=self.api("GET","artifacts/list",params=params)
            for entry in page.get("files",[]):
                if entry["is_dir"]:
                    raise ValueError("Diretório inesperado no inventário remoto")
                names.add(entry["path"])
            if not page.get("next_page_token"):
                return names
            params["page_token"]=page["next_page_token"]


def ingest(client, plan, lock):
    outcomes=[]
    owners={}
    # O lock do SQLite serializa processos deste workspace e não depende de unicidade de tags.
    with sqlite3.connect(lock,timeout=5) as conn:
        conn.execute("BEGIN IMMEDIATE")
        for item in plan:
            tags=item["tags"].copy()
            bundle=tags["artifact_bundle"]
            if not item["owner"]:
                tags["artifact_owner_run"]=owners[bundle]
            experiment=client.experiment(item["experiment"])
            matches=client.api("POST","runs/search",json={
                "experiment_ids":[experiment],"filter":f"tags.import_key = '{tags['import_key']}'",
                "run_view_type":"ALL",
            }).get("runs",[])
            if len(matches)>1:
                raise ValueError("Runs duplicados para a identidade")
            fresh=not matches
            if fresh:
                run=client.api("POST","runs/create",json={"experiment_id":experiment,
                    "run_name":item["model"],"start_time":int(time()*1000),
                    "tags":[{"key":key,"value":value} for key,value in tags.items()]})["run"]
            else:
                run=matches[0]
            rid=run["info"]["run_id"]
            if item["owner"]:
                owners[bundle]=rid
            existing={k:{p["key"]:p["value"] for p in run["data"].get(k,[])}
                      for k in ("tags","params","metrics")}
            if run["info"]["lifecycle_stage"]!="active" or run["info"]["status"] not in {"RUNNING","FINISHED"}:
                raise ValueError("Run existente fora da política de recuperação")
            complete=run["info"]["status"]=="FINISHED"
            batch={}
            for key,expected in (("params",item["params"]),("metrics",item["metrics"])):
                current=existing[key]
                if any(k not in expected or expected[k]!=v for k,v in current.items()) or (complete and current!=expected):
                    raise ValueError("Run existente divergente")
                batch[key]=[{"key":k,"value":v,**({"timestamp":int(time()*1000),"step":0} if key=="metrics" else {})}
                            for k,v in expected.items() if k not in current]
            if any(existing["tags"].get(k)!=v for k,v in tags.items()):
                raise ValueError("Tags existentes divergentes")
            files=item["files"] | ({"artifact-reference.json":canonical({"owner":owners[bundle],"bundle":bundle})} if not item["owner"] else {})
            remote_names=client.artifact_names(run)
            if remote_names-set(files) or (complete and remote_names!=set(files)):
                raise ValueError("Inventário remoto divergente")
            for file,body in files.items():
                current=client.artifact(run,file) if file in remote_names else None
                if current is not None and current!=body or complete and current is None:
                    raise ValueError("Artefato remoto divergente ou ausente")
                if current is None:
                    client.artifact(run,file,body=body)
                    if client.artifact(run,file)!=body:
                        raise ValueError("Transferência de artefato divergente")
            if not complete:
                if any(batch.values()):
                    client.api("POST","runs/log-batch",json={"run_id":rid,**batch})
                client.api("POST","runs/update",json={"run_id":rid,"status":"FINISHED","end_time":int(time()*1000)})
            outcomes.append({"run":rid,"experiment":item["experiment"],"model":item["model"],
                             "status":"reused" if complete else "created" if fresh else "resumed",
                             "artifact_count":len(files)})
    return outcomes


if __name__=="__main__":
    root=Path.cwd()
    items=prepare(root)
    reports=root/"data/reports"
    reports.mkdir(parents=True,exist_ok=True)
    outcomes=ingest(Tracking(),items,reports/"mlflow-import.lock")
    payload=canonical(outcomes)
    with (reports/f"mlflow-import-{time():.6f}.json").open("xb") as stream:
        stream.write(payload)
    print({s:sum(x["status"]==s for x in outcomes) for s in ("created","resumed","reused")})
