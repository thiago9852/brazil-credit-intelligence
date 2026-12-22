from datetime import date
from decimal import Decimal
from types import SimpleNamespace

from fastapi.testclient import TestClient
import pandas as pd
import pytest

from src.api.main import create_app


def fixture_repo():
    def gold(root):
        return {"snapshot":"fixture","stock":[{"competence":date(2026,10,1),"value":Decimal("12.340000000001"),"series_code":20539,"unit":"R$ milhões","mom":None,"yoy":None,"share_of_total":None}],
                "conditions":[],"residual":[]}
    def experiments(root):
        return {"contract":{"lineage":{"snapshot":"fixture"}}, "metrics":{"final":{"escore_mae":"12.5","mae":"12.4"}},
                "evaluation":[{"modelo":"hw_mul","h":1,"alvo":"2025-11","observado":Decimal("12.34"),"origem":"2025-10","previsto":None,"status":"fixture"}]}
    def predict(data):
        return pd.DataFrame([{"serie":20539,"modelo":"hw_mul","origem":"2025-10","alvo":"2025-11",
            "horizonte":int(data.horizonte.iloc[0]),"previsto":12.5,"unidade":"R$ milhões nominais",
            "uso":"retrospective_univariate_revised_only"}])
    return SimpleNamespace(gold=gold,experiments=experiments,model=lambda *_:SimpleNamespace(predict=predict))


@pytest.mark.parametrize("query",["horizonte=0","horizonte=4","horizonte=1.0","horizonte=x",
                                  "horizonte=1&origem=2026-10","horizonte=1&horizonte=2"])
def test_invalid_horizon_and_extras(query):
    with TestClient(create_app(fixture_repo()),base_url="http://localhost") as client:
        response=client.get("/api/v1/forecast/portfolio?"+query)
        assert response.status_code==422
        assert response.json()=={"erro":"Parâmetros inválidos"}


def test_readiness_contracts_and_precision():
    with TestClient(create_app(fixture_repo()),base_url="http://localhost") as c:
        assert c.get("/health").status_code==c.get("/ready").status_code==200
        assert c.get("/openapi.json").json()["openapi"].startswith("3.")
        assert c.get("/docs").status_code==c.get("/redoc").status_code==200
        assert c.get("/health",headers={"Host":"invalid.example"}).status_code==400
        assert c.get("/api/v1/credit/summary").json()["saldos"][0]["value"]=="12.340000000001"
        assert c.get("/api/v1/credit/history?start=2026-10&end=2026-09").status_code==422
        assert c.get("/api/v1/forecast/evaluation?modelo=hw_mul&competencia=2025-11").json()["previsoes"][0]["observado"]=="12.34"
        assert c.get("/api/v1/forecast/evaluation?competencia=2026-11").status_code==422
        assert c.get("/api/v1/models/metrics").json()["metricas"]["final"]["escore_mae"]=="12.5"
        assert c.get("/api/v1/forecast/portfolio?horizonte=1").json()["prospectivo"] is False


def test_partial_failure_and_redacted_logs(caplog):
    repo=fixture_repo()
    available_model=repo.model
    def fail(*_):
        raise ValueError("confidential fixture")
    repo.model=fail
    app=create_app(repo)
    with TestClient(app,base_url="http://localhost") as c:
        assert c.get("/ready").status_code==503
        assert c.get("/api/v1/forecast/portfolio?horizonte=1").status_code==503
        assert c.get("/api/v1/credit/summary").status_code==200
    assert "confidential fixture" not in caplog.text
    repo.model=available_model
    with TestClient(app,base_url="http://localhost") as c:
        assert c.get("/ready").status_code==200
        assert c.get("/api/v1/forecast/portfolio?horizonte=1").status_code==200


@pytest.mark.parametrize("divergence", ["alias", "version", "manifest"])
def test_registry_rejects_divergence_before_deserialization(monkeypatch, divergence):
    import mlflow.pyfunc
    import requests
    from src.api import config, repository

    monkeypatch.setattr(config, "RUN", "a" * 32)
    monkeypatch.setattr(config, "EXPERIMENT_ID", "17")

    class Session:
        headers={}
        def __enter__(self): return self
        def __exit__(self,*args): pass
        def get(self,url,**kwargs):
            explicit={"version":"1","run_id":config.RUN,"source":f"runs:/{config.RUN}/model",
                      "tags":[{"key":"package_id","value":config.PACKAGE}]}
            if url.endswith("/alias"):
                data={"model_version":explicit|{"version":"2" if divergence=="alias" else "1"}}
            elif url.endswith("/model-versions/get"):
                data={"model_version":explicit|{"version":"2" if divergence=="version" else "1"}}
            else:
                data={"run":{"info":{"artifact_uri":f"mlflow-artifacts:/17/{config.RUN}/artifacts","status":"FINISHED"}}}
            return SimpleNamespace(status_code=200,json=lambda:data,content=b'{}')

    monkeypatch.setattr(requests,"Session",Session)
    monkeypatch.setattr(mlflow.pyfunc,"load_model",lambda *_:pytest.fail("Desserialização indevida"))
    with pytest.raises(ValueError,match="pacote" if divergence=="manifest" else "Registry"):
        repository.model({},"http://127.0.0.1:5000")


@pytest.mark.parametrize("run, experiment_id", [("", "17"), ("a" * 32, "17/18"), ("", "")])
def test_unconfigured_registry_rejects_before_network(monkeypatch, run, experiment_id):
    import requests
    from src.api import config, repository

    monkeypatch.setattr(config, "RUN", run)
    monkeypatch.setattr(config, "EXPERIMENT_ID", experiment_id)

    def unexpected_session():
        pytest.fail("Conexão iniciada sem identidade do Registry")

    monkeypatch.setattr(requests, "Session", unexpected_session)
    with pytest.raises(ValueError, match="Identidade do Registry"):
        repository.model({}, "http://127.0.0.1:5000")
