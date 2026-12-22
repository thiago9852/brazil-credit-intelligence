"""Validação manual e somente leitura da origem retrospectiva SGS."""
from datetime import timedelta
import os
from pathlib import Path
from time import perf_counter
from urllib.error import URLError

import pendulum
from airflow.exceptions import AirflowFailException
from airflow.sdk import DAG, get_current_context, task

from src.orchestration import model_lifecycle as lifecycle
from src.orchestration.policy import check_isolation, state_root


with DAG(
    "sgs_forecast_lifecycle", start_date=pendulum.datetime(2026, 12, 3, tz="America/Sao_Paulo"),
    schedule=None, catchup=False, is_paused_upon_creation=True, max_active_runs=1,
    default_args={"retries": 0, "execution_timeout": timedelta(minutes=4)},
) as dag:
    def record(selected, evidence, status, **details):
        context = get_current_context()
        start = context["dag_run"].start_date
        elapsed = (pendulum.now("UTC") - start).total_seconds() if start else None
        return lifecycle.persist(state_root() / "model-lifecycle", context["run_id"], selected, evidence,
                                 {"result": status, "elapsed_seconds": elapsed,
                                  "prospective_authorized": False, **details})

    @task
    def resolve():
        try:
            selected = lifecycle.parameters(get_current_context()["dag_run"].conf or {})
            if selected["mode"] == "fixture" or "fixture_case" in selected:
                check_isolation("isolated_test", state_root() / "model-lifecycle/fixtures")
            return selected
        except (ValueError, RuntimeError):
            record({"snapshot": lifecycle.SNAPSHOT}, {}, "policy_blocked", stage="parameters")
            raise AirflowFailException("Parâmetros bloqueados pela política") from None

    @task
    def verify_inputs(selected):
        started = perf_counter()
        if "fixture_case" in selected:
            try:
                identity = lifecycle.recovery_fixture(state_root() / "model-lifecycle/fixtures",
                                                      selected["fixture_case"], recover=selected["mode"] == "recover")
                return {"fixture_identity": identity, "seconds": perf_counter() - started}
            except (OSError, ValueError):
                record(selected, {}, "policy_blocked", stage="checkpoint")
                raise AirflowFailException("Checkpoint rejeitado") from None
        if selected["mode"] == "fixture":
            return {"changes": lifecycle.classify({"2026-10": "1"}, {"2026-10": "2", "2026-11": "3"}),
                    "seconds": perf_counter() - started}
        try:
            root = Path(os.environ.get("BCI_LIFECYCLE_ROOT", "/opt/airflow/project"))
            return lifecycle.inspect_subprocess(root, selected) | {"seconds": perf_counter() - started}
        except Exception as exc:
            status = "policy_blocked" if isinstance(exc, ValueError) else "operational_failure"
            record(selected, {}, status, stage="inputs", failure=type(exc).__name__, seconds=perf_counter()-started)
            raise AirflowFailException("Validação dos insumos falhou") from None

    @task
    def validate_services(selected, evidence):
        started = perf_counter()
        mode = selected["mode"]
        result = {"registry": "not_applicable", "api": "not_applicable", "predictions": []}
        if mode == "fixture" or "fixture_case" in selected:
            return result | {"seconds": perf_counter() - started}
        try:
            result["registry"] = lifecycle.registry("http://tracking:5000")
            if mode in {"retrospective", "recover"}:
                result["predictions"] = lifecycle.retrospective("http://credit-api:8000", evidence)
                result["api"] = "verified"
            return result | {"seconds": perf_counter() - started}
        except Exception as exc:
            status = "operational_failure" if isinstance(exc, (URLError, TimeoutError)) else "policy_blocked"
            record(selected, evidence, status, stage="services", failure=type(exc).__name__,
                   dependencies=result, seconds=perf_counter()-started)
            raise AirflowFailException("Validação dos serviços falhou") from None

    @task
    def report(selected, evidence, services):
        mode = selected["mode"]
        if "fixture_case" in selected:
            if mode == "fixture":
                raise AirflowFailException("Interrupção controlada após checkpoint")
            return lifecycle.finalize_fixture(state_root() / "model-lifecycle/fixtures",
                                              selected["fixture_case"], evidence["fixture_identity"])
        status = ("evaluation_pending" if selected["snapshot"] != lifecycle.SNAPSHOT or any(evidence["changes"].values())
                  else "unchanged" if mode == "changes" else "retrospective_validated")
        milestones = {"selected": bool(evidence.get("contract")), "packaged": bool(evidence.get("contract")),
                      "registered": isinstance(services["registry"], dict),
                      "retrospective_validated": services["api"] == "verified",
                      "prospective_authorized": False}
        return record(selected, evidence, status, changes=evidence["changes"], dependencies=services,
                      input_seconds=evidence["seconds"], contract=evidence.get("contract"), milestones=milestones)

    selected = resolve()
    evidence = verify_inputs(selected)
    checks = validate_services(selected, evidence)
    report(selected, evidence, checks)
