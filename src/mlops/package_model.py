"""Empacota e registra somente a origem retrospectiva aprovada."""
import argparse
import hashlib
from importlib.metadata import version
import json
from pathlib import Path
from shutil import copyfile
import platform
import sqlite3
from tempfile import TemporaryDirectory
import warnings

import mlflow
from mlflow.models import infer_signature
from mlflow.tracking import MlflowClient
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from statsmodels.tools.sm_exceptions import ConvergenceWarning
from statsmodels.tsa.holtwinters import ExponentialSmoothing

from src.forecasting.backtesting import canonical
from src.forecasting.dataset import digest, load
from src.forecasting.final_evaluation import preflight, CONTRACT_HASH, SELECTION
from src.mlops.import_tracking import prepare, Tracking, FINAL
from src.mlops.verify_tracking import verify
from src.mlops.retrospective import RetrospectiveModel

URI="http://127.0.0.1:5000"
NAME="brazil-credit-portfolio-forecast"
ALIAS="retrospective-validated"
EXPERIMENT="brazil-credit/model-packaging"
ATOL=1e-6
RTOL=1e-12
RECOVERY_PACKAGE="4acc0aa058a323c5b69ddfbaf13d48b6cbc017232234fc1babd51daaaf86b2b0"


def files(folder):
    return {p.relative_to(folder).as_posix():digest(p) for p in sorted(folder.rglob("*"))
            if p.is_file() and p.name!="integrity.json" and "__pycache__" not in p.parts}


def validate(folder, expected=None):
    record=json.loads((folder/"integrity.json").read_bytes())
    if (record["files"]!=files(folder) or record["id"]!=hashlib.sha256(canonical(record["identity"])).hexdigest()
        or expected is not None and record!=expected):
        raise ValueError("Pacote divergente")
    return record


def reproduce(model, official):
    example=pd.DataFrame({"horizonte":pd.Series([1,2,3],dtype="int64")})
    result=model.predict(example) if hasattr(model,"metadata") else model.predict(None,example)
    if (result.alvo.tolist()!=official.alvo.tolist() or result.horizonte.tolist()!=[1,2,3]
        or set(result.origem)!={"2025-10"} or set(result.serie)!={20539}
        or set(result.modelo)!={"hw_mul"} or set(result.unidade)!={"R$ milhões nominais"}):
        raise ValueError("Calendário divergente")
    np.testing.assert_allclose(result.previsto,official.previsto.astype(float),rtol=RTOL,atol=ATOL)
    return example,result


def package(root, parent, contract, protocol, final):
    reference=pq.read_table(final/"previsoes.parquet",columns=["modelo","origem","alvo","h","previsto","status"],
                            filters=[("modelo","=","hw_mul"),("origem","=","2025-10")]).to_pandas().sort_values("h")
    if len(reference)!=3 or not reference.status.eq("ok").all():
        raise ValueError("Referência oficial incompleta")
    original=next(d for d in json.loads((final/"diagnosticos.json").read_bytes()) if d["origem"]=="2025-10")
    deps={p:version(p) for p in ("mlflow-skinny","cloudpickle","statsmodels","numpy","scipy","pandas")}
    identity={"contract_sha256":CONTRACT_HASH,"selection":SELECTION,"snapshot":contract["lineage"]["snapshot"],
              "protocol_sha256":contract["protocol_sha256"],"final":FINAL,"python":platform.python_version(),
              "dependencies":deps,"origin":"2025-10","n":224,"atol":ATOL,"rtol":RTOL,
              "code":{p:digest(Path(__file__).with_name(p)) for p in ("package_model.py","retrospective.py")}}
    key=hashlib.sha256(canonical(identity)).hexdigest()
    target=parent/key
    # Reuse the package already verified before the Registry download fix.
    recovery=parent/RECOVERY_PACKAGE
    if recovery.exists():
        prior=validate(recovery)
        if (prior["id"]==RECOVERY_PACKAGE and
            {k:v for k,v in prior["identity"].items() if k!="code"}==
            {k:v for k,v in identity.items() if k!="code"} and
            prior["identity"]["code"]["retrospective.py"]==identity["code"]["retrospective.py"]):
            target,key=recovery,RECOVERY_PACKAGE
    if target.exists():
        record=validate(target)
        if record["id"]!=key:
            raise ValueError("Identidade existente incompatível")
        reproduce(mlflow.pyfunc.load_model(str(target)),reference)
        return target,record,reference
    train,_=load(root,protocol)
    if len(train)!=224 or str(train.index[-1])!="2025-10":
        raise ValueError("Treino fora do recorte autorizado")
    settings=contract["configuration"]
    trend,damped,seasonal=settings["components"]
    y=train.to_numpy(dtype=float)
    scale=y[-1]
    if float(original["scale"])!=scale or not original["optimizer_success"]:
        raise ValueError("Normalização ou convergência oficial divergente")
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        fitted=ExponentialSmoothing(y/scale,trend=trend,damped_trend=damped,seasonal=seasonal,
                    seasonal_periods=settings["seasonal_period"], initialization_method=settings["initialization"]).fit(
                    optimized=settings["optimized"],method=settings["optimizer"],use_brute=settings["use_brute"],
                    remove_bias=settings["remove_bias"])
    if not fitted.mle_retvals.success or any(issubclass(w.category,ConvergenceWarning) for w in caught):
        raise ValueError("Ajuste sem convergência")
    for name,value in original["parameters"].items():
        if value is not None and np.asarray(value).dtype.kind in "fiu":
            np.testing.assert_allclose(fitted.params[name],value,rtol=RTOL,atol=1e-10)
    wrapped=RetrospectiveModel(fitted,scale)
    example,result=reproduce(wrapped,reference)
    with TemporaryDirectory(dir=parent) as temp:
        stage=Path(temp)/"model"
        source=Path(temp)/"src"/"mlops"
        source.mkdir(parents=True)
        copyfile(Path(__file__).with_name("retrospective.py"),source/"retrospective.py")
        mlflow.pyfunc.save_model(str(stage),python_model=wrapped,input_example=example,
             signature=infer_signature(example,result),code_paths=[str(source.parent)],
             pip_requirements=[f"{p}=={v}" for p,v in deps.items()])
        (stage/"contract.json").write_bytes(canonical(contract))
        (stage/"model-card.md").write_bytes((root/"docs/model_card.md").read_bytes())
        reproduction=result.assign(oficial=reference.previsto.astype(float).to_numpy())
        reproduction["diferença"]=reproduction.previsto-reproduction.oficial
        (stage/"reproduction.json").write_bytes(canonical(reproduction.to_dict("records")))
        (stage/"diagnostics.json").write_bytes(canonical({"converged":True,"scale":scale,
            "warnings":[str(w.message) for w in caught],"parameters":original["parameters"]}))
        record={"id":key,"identity":identity,"files":files(stage)}
        (stage/"integrity.json").write_bytes(canonical(record))
        validate(stage,record)
        reproduce(mlflow.pyfunc.load_model(str(stage)),reference)
        stage.rename(target)
    return target,record,reference


def remote_check(uri,record,reference):
    with TemporaryDirectory() as temp:
        path=Path(mlflow.artifacts.download_artifacts(artifact_uri=uri,dst_path=temp))
        # The Registry client adds this local receipt, which is not a model artifact.
        envelope=path/"registered_model_meta"
        if uri.startswith("models:/") and envelope.is_file() and "registered_model_meta" not in record["files"]:
            envelope.unlink()
        validate(path,record)
        reproduce(mlflow.pyfunc.load_model(str(path)),reference)


def register(target, record, reference, historical):
    client=MlflowClient(URI)
    experiment=client.get_experiment_by_name(EXPERIMENT)
    eid=experiment.experiment_id if experiment else client.create_experiment(EXPERIMENT)
    key=record["id"]
    tags={"package_id":key,"usage":"retrospective_univariate_revised_only","prospective":"unauthorized",
          "selection":SELECTION,"contract_sha256":CONTRACT_HASH,"final":FINAL,
          "snapshot":record["identity"]["snapshot"],"protocol_sha256":record["identity"]["protocol_sha256"],
          **historical}
    runs=client.search_runs([eid],f"tags.package_id = '{key}'",run_view_type=3)
    if len(runs)>1: raise ValueError("Runs de pacote duplicados")
    run=runs[0] if runs else client.create_run(eid,tags=tags,run_name="hw_mul · 2025-10")
    rid=run.info.run_id
    if run.info.lifecycle_stage!="active" or any(run.data.tags.get(k)!=v for k,v in tags.items()):
        raise ValueError("Run de pacote divergente")
    artifact_uri=f"runs:/{rid}/model"
    if run.info.status!="FINISHED":
        for name in sorted([*record["files"],"integrity.json"]):
            p=Path(name)
            folder=(Path("model")/p.parent).as_posix()
            listed={x.path for x in client.list_artifacts(rid,folder)}
            if (Path("model")/p).as_posix() in listed:
                with TemporaryDirectory() as temp:
                    old=Path(client.download_artifacts(rid,(Path("model")/p).as_posix(),temp))
                    if digest(old)!=digest(target/p): raise ValueError("Upload anterior divergente")
            else:
                client.log_artifact(rid,str(target/p),folder)
        remote_check(artifact_uri,record,reference)
        params={"model":"hw_mul","origin":"2025-10","training_count":"224",
                "trend":"add","seasonal":"mul","period":"12","damped":"false","optimizer":"L-BFGS-B"}
        observed=client.get_run(rid)
        if any(params.get(k)!=v for k,v in observed.data.params.items()):
            raise ValueError("Parâmetros do run divergentes")
        for name,value in params.items():
            if name not in observed.data.params:
                client.log_param(rid,name,value)
        rows=json.loads((target/"reproduction.json").read_bytes())
        delta=max(abs(row["diferença"]) for row in rows)
        old=observed.data.metrics.get("packaging_max_abs_difference")
        if old is not None and old!=delta:
            raise ValueError("Métrica de reprodução divergente")
        if old is None:
            client.log_metric(rid,"packaging_max_abs_difference",delta)
        client.set_terminated(rid)
    else:
        remote_check(artifact_uri,record,reference)
    from mlflow.exceptions import MlflowException
    try:
        client.get_registered_model(NAME)
    except MlflowException as exc:
        if exc.error_code!="RESOURCE_DOES_NOT_EXIST": raise
        client.create_registered_model(NAME,description="Pesquisa retrospectiva SGS 20539. Uso prospectivo e produção bloqueados.")
    versions=list(client.search_model_versions(f"name = '{NAME}'"))
    matching=[v for v in versions if v.tags.get("package_id")==key or v.run_id==rid]
    if len(matching)>1: raise ValueError("Versões duplicadas")
    metadata=tags | {"model":"hw_mul","family":"holt_winters","origin":"2025-10","training":"2007-03/2025-10",
                     "n":"224","unit":"R$ milhões nominais","point_in_time":"unverified","comparability":"unverified"}
    selected=matching[0] if matching else client.create_model_version(NAME,artifact_uri,rid,tags=metadata,
                  description="Origem fixa 2025-10. Holt-Winters aditivo/multiplicativo sem amortecimento.")
    if selected.run_id!=rid or any(selected.tags.get(k)!=v for k,v in metadata.items()):
        raise ValueError("Versão registrada divergente")
    remote_check(f"models:/{NAME}/{selected.version}",record,reference)
    alias=client.get_registered_model(NAME).aliases.get(ALIAS)
    if alias is not None and str(alias)!=str(selected.version): raise ValueError("Alias existente divergente")
    if alias is None: client.set_registered_model_alias(NAME,ALIAS,selected.version)
    remote_check(f"models:/{NAME}@{ALIAS}",record,reference)
    return {"package":key,"run":rid,"model":NAME,"version":selected.version,"alias":ALIAS}


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--verify-only",action="store_true")
    args=parser.parse_args()
    root=Path.cwd()
    base=root/"data/forecasting/v1"
    parent=base/"packages"
    parent.mkdir(exist_ok=True)
    mlflow.set_tracking_uri(URI)
    with sqlite3.connect(parent/"lock.db",timeout=5) as lock:
        lock.execute("BEGIN IMMEDIATE")
        contract,protocol,_=preflight(root)
        for line in (root/"data/reports/orchestration-official-hashes.log").read_text(encoding="utf-8-sig").splitlines():
            h,p=line.split(maxsplit=1)
            if digest(root/p)!=h: raise ValueError("Referência oficial divergente")
        plan=prepare(root)
        verify(Tracking(),plan)
        client=MlflowClient(URI)
        history={}
        for kind,tag in [("selection","selection_run"),("final-evaluation","final_run")]:
            eid=client.get_experiment_by_name("brazil-credit/"+kind).experiment_id
            matches=client.search_runs([eid],"params.model = 'hw_mul'")
            if len(matches)!=1: raise ValueError("Run histórico divergente")
            history[tag]=matches[0].info.run_id
        target,record,reference=package(root,parent,contract,protocol,base/"final"/FINAL)
        if args.verify_only:
            reproduce(mlflow.pyfunc.load_model(str(target)),reference)
            print(record["id"])
        else:
            print(json.dumps(register(target,record,reference,history)))


if __name__=="__main__":
    main()
