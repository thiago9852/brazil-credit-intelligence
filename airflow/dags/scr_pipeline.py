"""Orquestra o SCR em modo de fixture por padrão."""

import hashlib
import json
import logging
import os
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch

import pendulum
from airflow.sdk import DAG, Param, get_current_context, task
from airflow.exceptions import AirflowSkipException

from src.ingestion.bronze import REFERENCE, ingest, json_bytes, manifest_entries
from src.ingestion.scr import write_once
from src.storage.azure_blob import AzureBlobStorage
from src.storage.local import file_sha256
from src.storage.publish_scr import isolated_snapshot, plan, transfer, transfer_isolated
from src.transformation.silver import transform
from src.validation.scr import months
from src.orchestration.airflow_tasks import execute
from src.orchestration.fixtures import scr_rows
from src.orchestration.local import publish_local
from src.orchestration.policy import check_destination, check_isolation, state_root
from src.orchestration.selection import Selection, select_fixture, select_incremental

LOG = logging.getLogger(__name__)
TEST_PREFIX = "metadata/smoke/airflow-backfill-202610-v1"


class FixtureStorage:
    def __init__(self, root):
        self.root = root

    def upload(self, source, name, *, expected_sha256):
        data = source.read_bytes()
        if hashlib.sha256(data).hexdigest() != expected_sha256:
            raise ValueError("Hash local divergente")
        write_once(self.root / name, data)
        self.verify(name, expected_sha256=expected_sha256)

    def verify(self, name, *, expected_sha256):
        if file_sha256(self.root / name) != expected_sha256:
            raise ValueError("Hash de publicação divergente")


def fixture_response(url: str, scenario: str = "baseline") -> bytes:
    month = int(url.split("DataBase=", 1)[1].split(")", 1)[0])
    return json_bytes({"value": scr_rows(month, scenario)})


def all_requested_unavailable(bronze: str) -> bool:
    run = json.loads(Path(bronze).read_bytes())
    return bool(run["requested"]) and run["requested"] == run["unavailable"]


with DAG(
    "scr_bronze_silver",
    start_date=pendulum.datetime(2026, 12, 1, tz="America/Sao_Paulo"),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2), "execution_timeout": timedelta(minutes=20)},
    params={
        "environment": Param("fixture", enum=["fixture", "live"]),
        "mode": Param("incremental", enum=["incremental", "backfill", "offline", "analytics", "recover", "publish_local", "real_validation"]),
        "start": Param(None, type=["null", "integer"]),
        "end": Param(None, type=["null", "integer"]),
        "refresh": Param(None, type=["null", "boolean"]),
        "base": Param(None, type=["null", "string"]),
        "scenario": Param("baseline", enum=["baseline", "revision", "invalid", "fail_after_silver"]),
    },
) as dag:
    @task
    def prepare():
        context = get_current_context()
        config = dict(context["params"])
        if config["mode"] == "real_validation":
            raise AirflowSkipException("Fluxo de validação dedicado")
        live = config["environment"] == "live"
        if live:
            raise ValueError("Execução real depende de autorização posterior")
        if config["mode"] in {"offline", "analytics", "recover", "publish_local"}:
            if any(config[k] is not None for k in ("start", "end", "base", "refresh")):
                raise ValueError("Modo analítico usa exclusivamente a referência aprovada")
            return {**config, "official": True}
        if config["refresh"] is None:
            config["refresh"] = live and config["mode"] == "incremental"
        root = state_root()
        root = root if live else root / "orchestration" / "scr" / "fixtures" / config["mode"]
        start, end = config["start"], config["end"]
        if start is None and end is None and config["mode"] == "incremental":
            if live:
                end_time = context.get("data_interval_end") or context["dag_run"].run_after
                date = pendulum.instance(end_time).in_timezone("America/Sao_Paulo")
                first, last = date.subtract(months=2), date.subtract(months=1)
                start, end = first.year * 100 + first.month, last.year * 100 + last.month
            else:
                start, end = 202609, 202610
        if start is None or end is None:
            raise ValueError("Informe início e fim no formato AAAAMM")
        months(start, end)
        isolated = os.getenv("SCR_AIRFLOW_ISOLATED_BACKFILL") == "1"
        if isolated:
            if not (live and config["mode"] == "backfill" and start == end == 202610
                    and config["refresh"] is True and config["base"] is None):
                raise ValueError("O isolamento aceita apenas o backfill real de 202610 com refresh e sem base")
            root = root / "isolated-backfill-202610-v1"
        if config["base"]:
            base = (root / config["base"]).resolve()
            if not base.is_relative_to(root.resolve()):
                raise ValueError("Manifesto-base deve estar dentro do diretório de dados")
        elif isolated:
            base = None
        else:
            receipts = sorted((root / "reports" / "airflow").glob("*.json"))
            base = Path(json.loads(receipts[-1].read_bytes())["bronze"]) if receipts else None
            if live and base is None:
                base = root / REFERENCE
        if not live:
            check_isolation("isolated_test", root)
        run_id = context.get("run_id")
        return {**config, "root": str(root), "start": start, "end": end,
                "base": str(base) if base else None,
                "isolated": isolated,
                "run_key": hashlib.sha256(run_id.encode()).hexdigest() if run_id else None}

    @task
    def ingest_bronze(config):
        if config.get("official"):
            return None
        root = Path(config["root"])
        run_key = config.get("run_key")
        checkpoint = root / "reports" / "airflow_runs" / f"{run_key}.json" if run_key else None
        if checkpoint and checkpoint.is_file():
            return json.loads(checkpoint.read_bytes())["bronze"]
        args = root, config["mode"], config["start"], config["end"]
        options = {"base": Path(config["base"]) if config["base"] else None, "refresh": config["refresh"]}
        if config["environment"] == "fixture":
            def response(url):
                return fixture_response(url, config.get("scenario", "baseline"))
            if config.get("scenario") in {"revision", "invalid"}:
                options["refresh"] = True
            with patch("src.ingestion.scr.request_month", response):
                manifest = ingest(*args, **options)
            base = options["base"]
            if base and not all_requested_unavailable(str(manifest)):
                current = manifest_entries(manifest.read_bytes())
                previous = manifest_entries(base.read_bytes())
                if current == previous:
                    manifest = base
        else:
            manifest = ingest(*args, **options)
        if checkpoint:
            write_once(checkpoint, json_bytes({"bronze": str(manifest)}))
        LOG.info("Bronze validada em %s", manifest)
        return str(manifest)

    @task
    def transform_silver(config, bronze):
        if config.get("official"):
            return None
        if all_requested_unavailable(bronze):
            LOG.info("Consulta concluída sem novos dados; manifesto vigente preservado")
            return None
        root = Path(config["root"])
        source = isolated_snapshot(root, Path(bronze)) if config.get("isolated") else Path(bronze)
        manifest, reused = transform(root, source)
        LOG.info("Silver validada em %s; %s partições reutilizadas", manifest, reused)
        return str(manifest)

    @task
    def authorize(config, bronze, silver):
        """Aplica a política de manifestos e fixa a entrada por hash para o restante da execução."""
        if config.get("official") or not silver:
            return None
        root = Path(config["root"])
        select = select_fixture if config["environment"] == "fixture" else select_incremental
        selection = select("scr", root, Path(bronze), Path(silver))
        LOG.info("Entrada autorizada: origem=%s ambiente=%s silver=%s", selection.origin,
                 selection.environment, selection.silver_hash)
        return selection.as_list()

    @task
    def publish_verified(config, bronze, silver):
        if config.get("official"):
            return 0
        if silver is None and all_requested_unavailable(bronze):
            return 0
        root = Path(config["root"])
        isolated = config.get("isolated", False)
        source = isolated_snapshot(root, Path(bronze)) if isolated else Path(bronze)
        objects, manifests = plan(root, [source])
        expected = f"silver/manifests/{Path(silver).name}"
        if manifests.get(expected, (None,))[0] != Path(silver):
            raise ValueError("Manifesto Silver não corresponde à tarefa anterior")
        if config["environment"] == "fixture":
            check_destination("isolated_test", root, root / "published")
            transfer(FixtureStorage(root / "published"), objects, manifests, verify_only=False)
        else:
            if (os.getenv("AZURE_STORAGE_ACCOUNT"), os.getenv("AZURE_STORAGE_CONTAINER")) != (
                "live_disabled_account", "live-disabled-container",
            ):
                raise ValueError("Destino não autorizado")
            with AzureBlobStorage.from_airflow_certificate() as storage:
                if isolated:
                    return transfer_isolated(storage, objects, manifests, TEST_PREFIX)
                transfer(storage, objects, manifests, verify_only=False)
        return len(objects) + len(manifests)

    @task
    def gold_local(config, pinned):
        if not config.get("official"):
            if not pinned:
                return {"status": "no_new_data"}
            if config.get("scenario") == "fail_after_silver":
                raise ValueError("Falha de teste após Silver")
            data = Path(config["root"])
            selection = Selection.from_list(pinned)
            selection.verify(data, "scr")
            state = data / "analytics"
            result = execute("scr", data, state, "incremental", selection=selection)
            snapshot = Path(result["snapshot_path"])
            isolated = data if selection.environment == "isolated_test" else None
            result["publication"] = publish_local(snapshot, "scr", state / "published" / snapshot.name,
                                                  isolated_root=isolated)
            result["selection"] = {"origin": selection.origin, "environment": selection.environment,
                                   "bronze": selection.bronze_hash, "silver": selection.silver_hash}
            return result
        state = state_root() / "orchestration/scr"
        data = Path(os.getenv("BCI_OFFICIAL_DATA", "/opt/airflow/input"))
        result = execute("scr", data, state, "incremental")
        if config["mode"] in {"recover", "publish_local"}:
            snapshot = Path(result["snapshot_path"])
            result["publication"] = publish_local(snapshot, "scr", state / "published" / snapshot.name)
        return result

    @task
    def record(config, bronze, silver, objects, gold=None, pinned=None):
        context = get_current_context()
        if pinned:
            # O manifesto fixado precisa permanecer idêntico até o registro final.
            Selection.from_list(pinned).verify(Path(config["root"]), "scr")
        ref = hashlib.sha256(context["run_id"].encode()).hexdigest()
        if config.get("official"):
            state = state_root() / "orchestration/scr"
            write_once(state / "receipts" / f"{ref}.json", json_bytes({"dag": "scr_bronze_silver", "run": context["run_id"], **gold}))
            return
        # Backfills manuais não substituem a base incremental.
        group = "airflow" if config["mode"] == "incremental" else "airflow-backfill"
        logical_date = context.get("logical_date") or context["dag_run"].run_after
        path = Path(config["root"]) / "reports" / group / f"{logical_date:%Y%m%dT%H%M%S}-{ref}.json"
        no_data = silver is None and all_requested_unavailable(bronze)
        data = {"bronze": config["base"] if no_data else bronze,
                "consultation_manifest": bronze, "silver": silver,
                "objects": len(objects) if isinstance(objects, list) else objects,
                "status": "no_new_data" if no_data else "published",
                "unavailable": json.loads(Path(bronze).read_bytes())["unavailable"],
                "competencies": len(manifest_entries(Path(bronze).read_bytes()))}
        data["rows"] = json.loads(Path(bronze).read_bytes())["rows"]
        if config.get("isolated"):
            data["azure"] = objects
            data["run_id"] = context["run_id"]
            data["quality"] = json.loads(Path(silver).read_bytes())["competencies"]["202610"]["quality"]
        data["gold"] = gold
        data["selection"] = pinned
        write_once(path, json_bytes(data))
        LOG.info("Resultado da execução: %s", data)

    @task
    def validate_real():
        context = get_current_context()
        if context["params"]["mode"] != "real_validation":
            raise AirflowSkipException("Validação real não selecionada")
        from src.orchestration.real_validation import verify_run

        return verify_run("scr", context["run_id"])

    validate_real()
    options = prepare()
    bronze_path = ingest_bronze(options)
    silver_path = transform_silver(options, bronze_path)
    pinned = authorize(options, bronze_path, silver_path)
    published = publish_verified(options, bronze_path, silver_path)
    gold = gold_local(options, pinned)
    published >> gold
    record(options, bronze_path, silver_path, published, gold, pinned)
