"""Execução manual e local de verificações da plataforma."""
import argparse
from datetime import datetime, timezone, timedelta
from decimal import Decimal
import json
from pathlib import Path
import shutil
from time import perf_counter
from uuid import uuid4

from src.api import config
from src.ingestion.scr import write_once
from src.monitoring import data, policy, services
from src.orchestration.model_lifecycle import CONTRACT, SNAPSHOT, inspect_inputs


def metrics(root):
    from src.forecasting.model_selection import APPROVED
    from src.mlops.import_tracking import FINAL

    base = root / "data/forecasting/v1"
    datasets = {}
    for label, path in {"baselines": base / APPROVED["5.1"][0],
                        "development": base / APPROVED["5.2"][0], "final": base / "final" / FINAL}.items():
        rows = json.loads((path / "metricas.json").read_bytes(), parse_float=lambda value: str(Decimal(value)))
        datasets[label] = [row for row in rows if row["modelo"] in {"hw_mul", "naive", "seasonal_naive"}]
    return {"classification": "retrospective_experimental", **datasets,
            "interpretation": "Viés passou de positivo a negativo; aumento do MAE concentrou-se em h=2 e h=3.",
            "prospective_performance": "NOT_APPLICABLE"}


def run(root, requested):
    checks = []

    def check(name, fn, *, critical=True, enabled=True, warning=lambda _: False):
        started = perf_counter()
        result = {"check": name, "critical": critical, "state": "NOT_CHECKED"}
        evidence = None
        if enabled:
            try:
                evidence = fn()
                result |= {"state": "WARNING" if warning(evidence) else "PASS", "evidence": evidence}
            except Exception as exc:
                result |= {"state": "FAIL", "error": type(exc).__name__}
        result["seconds"] = round(perf_counter() - started, 3)
        checks.append(result)
        return evidence

    check("official_data", lambda: data.inspect(root))
    evidence = check("frozen_contract_and_experiments", lambda: inspect_inputs(
        root, {"snapshot": SNAPSHOT, "manifest_sha256": None}))
    check("experimental_metrics", lambda: metrics(root), enabled=evidence is not None)
    check("tracking_registry", lambda: services.model(root, evidence), enabled="mlflow" in requested and evidence is not None)
    check("api_and_lifecycle", lambda: services.api(evidence), enabled="api" in requested and evidence is not None)
    check("airflow_scheduler", services.pipelines, enabled="airflow" in requested,
          warning=lambda value: bool(value["failures_requiring_context"]))
    check("runtime_inventory", services.resources, enabled="airflow" in requested, critical=False)
    check("serving_security", services.serving_security, enabled=requested == {"airflow", "api", "mlflow"})
    checks.append({"check": "windows_secret_acl", "critical": False, "state": "WARNING",
                   "evidence": "Ressalva aberta. Ver docs/api_validation.md."})
    checks.append({"check": "prospective_performance", "critical": False, "state": "NOT_APPLICABLE"})
    return {"id": uuid4().hex, "timestamp": datetime.now(timezone(timedelta(hours=-3))).isoformat(),
            "policy_version": policy.VERSION, "result": policy.consolidate(checks), "checks": checks,
            "requested_services": sorted(requested), "disk_free_bytes": shutil.disk_usage(root).free,
            "model": {"name": config.NAME, "version": config.VERSION, "alias": config.ALIAS,
                      "run": config.RUN, "package": config.PACKAGE, "contract_sha256": CONTRACT},
            "limitations": ["ACL Windows com concessão residual", "Disponibilidade point-in-time não comprovada",
                            "Comparabilidade uniforme não comprovada", "Alteração de dados não comprova drift",
                            "Azure fora desta verificação", "Medições pontuais, sem teste de carga"]}


def save(root, report):
    dest = root / "data/reports/monitoring/v1" / report["id"]
    lines = ["# Monitoramento local", "", f"Resultado **{report['result']}**", "",
             "| Verificação | Estado |", "| --- | --- |"]
    lines.extend(f"| {c['check']} | {c['state']} |" for c in report["checks"])
    lines += ["", "Confira o JSON para evidências e limitações.", ""]
    write_once(dest / "summary.md", "\n".join(lines).encode())
    write_once(dest / "report.json", json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False).encode())
    return dest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--service", choices=("api", "mlflow", "airflow"), action="append", default=[])
    args = parser.parse_args()
    root = Path.cwd()
    report = run(root, set(args.service))
    print(report["result"], save(root, report).relative_to(root))
    return {"PASS": 0, "WARNING": 0, "FAIL": 1, "NOT_CHECKED": 2}[report["result"]]


if __name__ == "__main__":
    raise SystemExit(main())
