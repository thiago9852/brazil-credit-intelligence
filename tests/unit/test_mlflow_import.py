import pytest

from src.mlops.import_tracking import audit_artifact, ingest, metrics_for


def test_metrics_keep_distinct_maes_and_partial_namespace():
    row={"período":"total","h":"todos","mae":"26557.51","escore_mae":"27408.64",
         "rmse":"37660.4","mase":"0.08","viés":"-15767.04","n":33,"falhas":0,"n_mase":33}
    valid=metrics_for([row],True)
    assert valid["mae_primary"]==27408.64 and valid["mae_grouped"]==26557.51
    partial=metrics_for([row | {"escore_mae":None,"falhas":3}],False)
    assert "mae_grouped" not in partial and partial["diagnostic_mae_grouped"]==26557.51


def test_artifact_review():
    audit_artifact("ok.json",b'{"value":1}')
    with pytest.raises(ValueError):
        audit_artifact("private.json",b'{"path":"/home/private/file"}')


class MemoryTracking:
    def __init__(self):
        self.runs=[]
        self.files={}
        self.interrupt=True

    def experiment(self,name):
        return "1"

    def api(self,method,endpoint,*,json):
        if endpoint=="runs/search":
            return {"runs":self.runs}
        if endpoint=="runs/create":
            run={"info":{"run_id":"one","status":"RUNNING","lifecycle_stage":"active"},
                 "data":{"tags":json["tags"]}}
            self.runs.append(run)
            return {"run":run}
        if endpoint=="runs/log-batch":
            self.runs[0]["data"].update(metrics=json["metrics"],params=json["params"])
        if endpoint=="runs/update":
            self.runs[0]["info"]["status"]=json["status"]

    def artifact(self,run,name,*,body=None):
        if body is None:
            return self.files.get(name)
        self.files[name]=body
        if self.interrupt:
            self.interrupt=False
            raise OSError("interrupção simulada")

    def artifact_names(self,run):
        return set(self.files)


def test_recovers_and_checks_existing_without_duplication(tmp_path):
    client=MemoryTracking()
    lock=tmp_path/"lock.db"
    plan=[{"experiment":"test","owner":True,"model":"naive","tags":{"artifact_bundle":"fixture","import_key":"abc"},
           "params":{"model":"naive"},"metrics":{"mae_primary":1.0},"files":{"data.json":b"{}"}}]
    with pytest.raises(OSError):
        ingest(client,plan,lock)
    assert ingest(client,plan,lock)[0]["status"]=="resumed"
    assert ingest(client,plan,lock)[0]["status"]=="reused"
    assert len(client.runs)==1
    client.files["data.json"]=b"[]"
    with pytest.raises(ValueError,match="divergente"):
        ingest(client,plan,lock)
    client.runs.append(client.runs[0])
    with pytest.raises(ValueError,match="duplicados"):
        ingest(client,plan,lock)
