"""Leitura exclusiva dos artefatos com identidade fixada."""
from decimal import Decimal
from time import monotonic
from src.api.startup import stage
import json
from pathlib import Path
from urllib.parse import urlsplit

import pandas as pd
import pyarrow.parquet as pq

from src.api import config as cfg
from src.forecasting.dataset import digest
from src.forecasting.model_selection import APPROVED
from src.forecasting.final_evaluation import preflight

from src.mlops.import_tracking import FINAL
from src.forecasting.smoothing_experiment import load_verified
from src.mlops.package_model import validate, reproduce


def gold(root):
    snapshot="e5b839833a2cb484dee514bdabd343b704de665b41f3b2270a3f9273ed6ee584"
    folder=root/"data/sgs/gold/v1"/snapshot
    path=folder/"manifest.json"
    with stage("gold_manifest"):
        if digest(path)!="9ce18988afdbe7369ea7a35d8b3e2a2dd6cdb42ea93a6cabedff47c73c12cdbf":
            raise ValueError("Gold divergente")
        products=json.loads(path.read_bytes())["stable"]["products"]
    def read(name,columns):
        item=products[name]
        p=(folder/item["path"]).resolve(strict=True)
        with stage("hash_" + name):
            if not p.is_relative_to(folder.resolve()) or digest(p)!=item["sha256"]:
                raise ValueError("Parquet divergente")
        with stage("read_" + name), pq.ParquetFile(p,page_checksum_verification=True) as file:
            return file.read(columns=columns).to_pylist()

    stocks=read("mart_sgs_credit_stock",["series_code","competence","value","unit","mom","yoy","share_of_total"])
    stock=[r for r in stocks if r["unit"]=="R$ milhões" and str(r["competence"])[:7]>="2007-03"]
    conditions=read("mart_sgs_credit_conditions",["series_code","competence","value","unit"])
    residual=read("mart_sgs_reconciliation",["competence","client_residual","resource_residual"])
    return {"snapshot":snapshot,"stock":stock,"conditions":conditions,"residual":residual}


def experiments(root):
    base=root/"data/forecasting/v1"
    final=base/"final"/FINAL
    if digest(final/"manifest.json")!=cfg.FINAL_MANIFEST:
        raise ValueError("Manifesto final divergente")
    with stage("experimental_manifest_hashes"):
        contract,_,_=preflight(root)
    inputs={key:base/identifier for key,(identifier,_) in APPROVED.items()}
    inputs["final"]=final
    metrics={}
    with stage("final_artifact_hashes"):
        load_verified(final)
    with stage("experimental_reads"):
        for name,folder in inputs.items():
            metrics[name]=json.loads((folder/"metricas.json").read_bytes(),parse_float=Decimal)
        with pq.ParquetFile(final/"previsoes.parquet",page_checksum_verification=True) as file:
            rows=file.read(columns=["modelo","origem","alvo","h","observado","previsto","status"]).to_pylist()
    return {"contract":contract,"metrics":metrics,"evaluation":rows}


def model(experiment, tracking):
    expected = cfg.registry_artifact_uri()
    import mlflow
    import requests
    from tempfile import TemporaryDirectory
    from importlib.metadata import version
    import platform

    parsed=urlsplit(tracking)
    if (parsed.scheme!="http" or parsed.hostname not in {"127.0.0.1","tracking","localhost"}
        or parsed.port!=5000 or parsed.username or parsed.password or parsed.path or parsed.query or parsed.fragment):
        raise ValueError("Tracking fora do escopo")
    with requests.Session() as session, TemporaryDirectory() as tmp:
        session.trust_env=False
        # O destino TCP interno usa o DNS do Compose. O Host aceito é o do serviço local.
        session.headers["Host"]="127.0.0.1:5000"

        deadline = monotonic() + 35

        def fetch(path, **kwargs):
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise TimeoutError("Tempo total do Tracking excedido")
            response=session.get(tracking+path, timeout=(min(3, remaining), min(8, remaining)), allow_redirects=False, **kwargs)
            if response.status_code!=200:
                raise ValueError("Tracking indisponível ou incompatível")
            return response

        with stage("tracking_connection"):
            fetch("/health")
        with stage("registry_version"):
            explicit=fetch("/api/2.0/mlflow/model-versions/get",
                       params={"name":cfg.NAME,"version":cfg.VERSION}).json()["model_version"]
            alias=fetch("/api/2.0/mlflow/registered-models/alias",
                        params={"name":cfg.NAME,"alias":cfg.ALIAS}).json()["model_version"]
        tags={t["key"]:t["value"] for t in explicit.get("tags",[])}
        if (str(explicit["version"])!=cfg.VERSION or str(alias["version"])!=cfg.VERSION
            or explicit["run_id"]!=cfg.RUN or alias["run_id"]!=cfg.RUN
            or tags.get("package_id")!=cfg.PACKAGE or explicit["source"]!=f"runs:/{cfg.RUN}/model"):
            raise ValueError("Identidade do Registry divergente")
        run=fetch("/api/2.0/mlflow/runs/get",params={"run_id":cfg.RUN}).json()["run"]
        uri=run["info"]["artifact_uri"]
        if uri!=expected or run["info"]["status"]!="FINISHED":
            raise ValueError("Run de empacotamento divergente")
        prefix="/api/2.0/mlflow-artifacts/artifacts/"+uri.removeprefix("mlflow-artifacts:/")+"/model/"
        folder=Path(tmp)
        with stage("package_manifest_download"):
            manifest=fetch(prefix+"integrity.json").content
        path=folder/"integrity.json"
        path.write_bytes(manifest)
        if digest(path)!=cfg.PACKAGE_HASH:
            raise ValueError("Identidade do pacote divergente")
        with stage("package_download"):
            for name in json.loads(manifest)["files"]:
                dest=folder/name
                if not dest.resolve().is_relative_to(folder.resolve()):
                    raise ValueError("Caminho de pacote inválido")
                dest.parent.mkdir(parents=True,exist_ok=True)
                dest.write_bytes(fetch(prefix+name).content)
        with stage("package_integrity"):
            record=validate(folder)
        if (record["id"]!=cfg.PACKAGE or platform.python_version()!=record["identity"]["python"]
            or any(version(k)!=v for k,v in record["identity"]["dependencies"].items())):
            raise ValueError("Runtime ou pacote incompatível")
        with stage("pyfunc_load"):
            loaded=mlflow.pyfunc.load_model(str(folder))
        frame=pd.DataFrame([r for r in experiment["evaluation"] if r["modelo"]=="hw_mul" and
                            r["origem"]=="2025-10"]).sort_values("h")
        with stage("reference_predictions"):
            _, result=reproduce(loaded,frame)
            if len(result)!=3:
                raise ValueError("Reprodução incompleta")
        return loaded
