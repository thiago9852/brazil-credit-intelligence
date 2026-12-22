"""Consultas integradas em endpoints locais e metadados do Airflow."""
import json
import subprocess
from urllib.error import HTTPError

from src.api import config
from src.orchestration.model_lifecycle import get, registry, retrospective

DAGS = ("scr_bronze_silver", "sgs_bronze_silver_gold", "sgs_forecast_lifecycle")


def model(root, evidence):
    from src.mlops.import_tracking import Tracking, prepare
    from src.mlops.verify_tracking import verify

    base = "http://127.0.0.1:5000"
    identity = registry(base)
    versions = get(base, "/api/2.0/mlflow/model-versions/search",
                   {"filter": f"name = '{config.NAME}'"})["model_versions"]
    if [(str(item["version"]), item["run_id"]) for item in versions] != [(config.VERSION, config.RUN)]:
        raise ValueError("Inventário de versões divergente")
    experiments = verify(Tracking(), prepare(root))
    packaging = get(base, "/api/2.0/mlflow/experiments/get-by-name",
                    {"experiment_name": "brazil-credit/model-packaging"})["experiment"]
    runs = Tracking().api("POST", "runs/search", json={"experiment_ids": [packaging["experiment_id"]], "run_view_type": "ALL"})
    if runs.get("next_page_token") or [run["info"]["run_id"] for run in runs["runs"]] != [config.RUN]:
        raise ValueError("Inventário de empacotamento divergente")
    return {"identity": identity, "experiments": experiments, "packaging_runs": 1}


def api(evidence):
    from src.api.verify_local import verify

    return verify() | {"predictions": retrospective("http://127.0.0.1:8000", evidence)}


def pipelines():
    try:
        health = get("http://127.0.0.1:8088", "/api/v2/monitor/health")
    except HTTPError as exc:
        raise OSError("Saúde do Airflow indisponível") from exc
    if any(health[key]["status"] != "healthy" for key in ("metadatabase", "scheduler")):
        raise OSError("Scheduler ou banco indisponível")
    query = """SELECT json_build_object(
      'dags', (SELECT json_agg(row_to_json(d)) FROM
        (SELECT dag_id,is_paused,next_dagrun FROM dag WHERE dag_id IN
         ('scr_bronze_silver','sgs_bronze_silver_gold','sgs_forecast_lifecycle') ORDER BY dag_id) d),
      'runs', (SELECT json_agg(row_to_json(r)) FROM
        (SELECT run_id, dag_id, state, EXTRACT(epoch FROM end_date-start_date) AS seconds,
          CASE WHEN dag_id='sgs_forecast_lifecycle' AND conf->>'fixture_case' IS NOT NULL THEN 'fixture'
               WHEN conf->>'mode' IN ('fixture','incremental','backfill') THEN 'requires_context'
               WHEN conf->>'mode'='real_validation' THEN 'real_validation' ELSE 'unspecified' END AS classification,
          (SELECT json_agg(json_build_object('task',t.task_id,'state',t.state,'tries',t.try_number,'seconds',t.duration)
            ORDER BY t.task_id) FROM task_instance t WHERE t.dag_id=x.dag_id AND t.run_id=x.run_id) AS tasks
         FROM (SELECT *,row_number() OVER(PARTITION BY dag_id ORDER BY id DESC) AS n FROM dag_run
               WHERE dag_id IN ('scr_bronze_silver','sgs_bronze_silver_gold','sgs_forecast_lifecycle')) x
         WHERE n <= 5 ORDER BY dag_id,n) r))"""
    # A transação e a consulta são fixas e somente leitura.
    result = subprocess.run(["docker", "exec", "brazil-credit-intelligence-airflow-db-1",
                             "psql", "-U", "airflow", "-d", "airflow", "-Atq", "-v", "ON_ERROR_STOP=1",
                             "-c", "BEGIN READ ONLY; " + query + "; ROLLBACK;"],
                            capture_output=True, check=True, timeout=20)
    data = json.loads(result.stdout)
    if [item["dag_id"] for item in data["dags"]] != list(DAGS) or any(
        not item["is_paused"] or item["next_dagrun"] is not None for item in data["dags"]
    ):
        raise ValueError("Estado esperado dos DAGs divergente")
    failures = [r["run_id"] for r in data["runs"] if r["state"] == "failed" and r["classification"] != "fixture"]
    return data | {"scheduler": "healthy", "failures_requiring_context": failures,
                   "fixture_recovery": [r for r in data["runs"] if r["classification"] == "fixture"]}


def resources():
    def docker(*args):
        return subprocess.run(["docker", *args], capture_output=True, check=True, timeout=20,
                              encoding="utf-8").stdout.splitlines()

    return {"memory_samples": docker("stats", "--no-stream", "--format", "{{.Name}} {{.MemUsage}}"),
            "images": docker("image", "ls", "--format", "{{.Repository}} {{.Size}}"),
            "published_ports": docker("ps", "--format", "{{.Names}} {{.Ports}}")}


def serving_security():
    cmd = ["docker", "inspect", "bci-api-credit-api-1", "bci-mlops-tracking-1",
           "brazil-credit-intelligence-airflow-1", "--format",
           '{{json .Config.User}} {{json .HostConfig.PortBindings}} {{json .Mounts}}']
    result = subprocess.run(cmd, capture_output=True, check=True, timeout=20, encoding="utf-8")
    decoder = json.JSONDecoder()
    records = []
    for line in result.stdout.splitlines():
        user, cursor = decoder.raw_decode(line)
        rest = line[cursor:].lstrip()
        bindings, cursor = decoder.raw_decode(rest)
        mounts = json.loads(rest[cursor:])
        if not user or user.split(":")[0] in {"0", "root"}:
            raise ValueError("Usuário do serviço divergente")
        if any(binding["HostIp"] != "127.0.0.1"
               for values in (bindings or {}).values() for binding in values or []):
            raise ValueError("Porta fora de loopback")
        if any(m["RW"] for m in mounts if m["Type"] == "bind"):
            raise ValueError("Montagem de origem gravável")
        records.append({"user": user, "binds_read_only": True, "loopback": True})
    if len(records) != 3:
        raise ValueError("Inventário de segurança incompleto")
    return records
