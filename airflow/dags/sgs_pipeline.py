"""Orquestra o SGS em modo offline ou fixture isolada."""

from datetime import date, timedelta
import hashlib
import json
import os
from pathlib import Path
from unittest.mock import patch

from airflow.sdk import DAG, Param, get_current_context, task
from airflow.exceptions import AirflowSkipException
import pendulum

from src.ingestion.sgs import collect, load_manifest
from src.ingestion.scr import write_once
from src.transformation.sgs import transform
from src.orchestration.airflow_tasks import execute
from src.orchestration.local import publish_local, publish_sgs_fixture
from src.orchestration.policy import check_isolation, state_root
from src.orchestration.selection import Selection, select_fixture


with DAG(
    "sgs_bronze_silver_gold",
    start_date=pendulum.datetime(2026, 12, 1, tz="America/Sao_Paulo"),
    schedule=None,
    max_active_runs=1,
    catchup=False,
    is_paused_upon_creation=True,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=15), "execution_timeout": timedelta(minutes=25)},
    params={"mode": Param("offline", enum=["offline", "analytics", "recover", "publish_local", "incremental", "backfill", "real_validation"]),
            "through": Param(None, type=["null", "string"]),
            "scenario": Param("baseline", enum=["baseline", "revision", "empty", "invalid", "fail_after_silver"])},
) as dag:
    @task
    def prepare():
        ctx = get_current_context()
        mode, through = (ctx["params"][k] for k in ("mode", "through"))
        if mode == "real_validation":
            raise AirflowSkipException("Fluxo de validação dedicado")
        fixture = mode in {"incremental", "backfill"}
        scenario = ctx["params"]["scenario"]
        if not fixture and scenario != "baseline":
            raise ValueError("Cenário sintético só é aceito em fixture")
        if not fixture and through is not None:
            raise ValueError("Janela só é aceita em fixture")
        cutoff = date.fromisoformat(through or "2026-10-31")
        if fixture and cutoff.year != 2026:
            raise ValueError("Fixture SGS limitada a 2026")
        state = state_root() / "orchestration/sgs"
        if fixture:
            check_isolation("isolated_test", state / "fixtures" / mode)
        return {"mode": mode, "fixture": fixture, "through": cutoff.isoformat(), "state": str(state),
                "run": ctx["run_id"], "scenario": scenario}

    @task
    def bronze(config):
        if not config["fixture"]:
            return None
        state = Path(config["state"]) / "fixtures" / config["mode"]
        window = date.fromisoformat(config["through"])
        candidates = []
        if config["mode"] == "incremental":
            for path in (state / "bronze/manifests").glob("*.json"):
                document = load_manifest(path)
                if date.fromisoformat(document["cutoff"]) <= window:
                    candidates.append(path)
        base = max(candidates, key=lambda p: (p.stat().st_mtime_ns, p.name), default=None)
        data = {
            "baseline": b'[{"data":"01/01/2026","valor":"1.20"}]',
            "revision": b'[{"data":"01/01/2026","valor":"1.21"}]',
            "empty": b'[]',
            "invalid": b'[{"data":"01/01/2026","valor":"invalid"}]',
            "fail_after_silver": b'[{"data":"01/01/2026","valor":"1.20"}]',
        }[config["scenario"]]
        if config["scenario"] == "empty":
            return {"status": "no_new_data", "path": str(base) if base else None}
        with patch("src.ingestion.sgs.request_month", return_value=data):
            result = collect(state, date.fromisoformat(config["through"]), [20539], base=base, start_year=2026)
        document = load_manifest(result)
        status = "unchanged" if result == base else "revised" if document["revisions"] else "updated"
        return {"path": str(result), "status": status}

    @task
    def silver(config, selected):
        if selected is None or selected["status"] == "no_new_data":
            return None
        state = Path(config["state"]) / "fixtures" / config["mode"]
        return str(transform(state, Path(selected["path"])))

    @task
    def authorize(config, bronze_input, selected):
        """Aplica a política de manifestos e fixa a entrada por hash para o restante da execução."""
        if not config["fixture"] or not selected:
            return None
        root = Path(config["state"]) / "fixtures" / config["mode"]
        return select_fixture("sgs", root, Path(bronze_input["path"]), Path(selected)).as_list()

    @task
    def gold(config, pinned):
        if config["fixture"]:
            if not pinned:
                return {"status": "no_new_data"}
            if config["scenario"] == "fail_after_silver":
                raise ValueError("Falha de teste após Silver")
            root = Path(config["state"]) / "fixtures" / config["mode"]
            selection = Selection.from_list(pinned)
            selection.verify(root, "sgs")
            result = execute("sgs", root, root / "analytics", "official", selection=selection)
            result["upstream_publication"] = publish_sgs_fixture(root, selection)
            result["selection"] = {"origin": selection.origin, "environment": selection.environment,
                                   "bronze": selection.bronze_hash, "silver": selection.silver_hash}
            return result
        root = Path(os.getenv("BCI_OFFICIAL_DATA", "/opt/airflow/input")) / "sgs"
        return execute("sgs", root, Path(config["state"]), "official")

    @task
    def publish(config, result):
        if config["fixture"] and "snapshot_path" in result:
            snapshot = Path(result["snapshot_path"])
            root = Path(config["state"]) / "fixtures" / config["mode"]
            return publish_local(snapshot, "sgs", root / "analytics" / "published" / snapshot.name,
                                 isolated_root=root)
        if not config["fixture"] and config["mode"] in {"recover", "publish_local"}:
            snapshot = Path(result["snapshot_path"])
            return publish_local(snapshot, "sgs", Path(config["state"]) / "published" / snapshot.name)
        return {"azure_put": 0}

    @task
    def record(config, selected, output, result, receipt, pinned=None):
        state = Path(config["state"])
        if pinned:
            Selection.from_list(pinned).verify(state / "fixtures" / config["mode"], "sgs")
        run_id = hashlib.sha256(config["run"].encode()).hexdigest()
        record = {"dag": "sgs_bronze_silver_gold", "run": config["run"], "source": "sgs",
                  "through": config["through"], "bronze": selected, "silver": output,
                  "gold": result, "publication": receipt, "selection": pinned}
        if selected and selected["path"]:
            manifest = load_manifest(Path(selected["path"]))
            record.update(rows=sum(c["rows"] for c in manifest["chunks"]), revisions=len(manifest["revisions"]))
        write_once(state / "receipts" / f"{run_id}.json", (json.dumps(record, sort_keys=True) + "\n").encode())

    @task
    def validate_real():
        context = get_current_context()
        if context["params"]["mode"] != "real_validation":
            raise AirflowSkipException("Validação real não selecionada")
        from src.orchestration.real_validation import verify_run

        return verify_run("sgs", context["run_id"])

    validate_real()
    options = prepare()
    selected = bronze(options)
    transformed = silver(options, selected)
    pinned = authorize(options, selected, transformed)
    product = gold(options, pinned)
    receipt = publish(options, product)
    record(options, selected, transformed, product, receipt, pinned)
