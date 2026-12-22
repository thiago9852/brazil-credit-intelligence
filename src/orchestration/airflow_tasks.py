"""Fronteira de execução local para as tarefas analíticas Airflow."""

import json
import os
from pathlib import Path
import subprocess
import sys


def execute(source, data, state, snapshot, silver=None, *, selection=None):
    interpreter = os.getenv("BCI_ANALYTICS_PYTHON", sys.executable)
    env = {key: value for key, value in os.environ.items()
           if not key.startswith(("AIRFLOW__", "AZURE_", "SCR_AIRFLOW_"))}
    if interpreter.startswith("/opt/bci-analytics/"):
        env.update(PYTHONHOME="/opt/bci-analytics", LD_LIBRARY_PATH="/opt/bci-analytics/lib")
    args = [interpreter, "-m", "src.orchestration.analytics", source, str(data), str(state), snapshot]
    if silver:
        args.append(str(silver))
    if selection:
        args.extend(("--selection", json.dumps(selection.as_list())))
        if selection.environment == "isolated_test":
            # Temporários próprios do ambiente de teste, dentro da raiz isolada.
            scratch = Path(state) / ".tmp"
            scratch.mkdir(parents=True, exist_ok=True)
            env.update(TMPDIR=str(scratch), TEMP=str(scratch), TMP=str(scratch))
    result = subprocess.run(args, env=env, capture_output=True, text=True, encoding="utf-8", timeout=1100)
    if result.returncode:
        # Resumo da causa; detalhes dbt permanecem nos logs locais da fonte.
        reason = ((getattr(result, "stderr", "") or "").strip().splitlines() or [""])[-1][:300]
        raise RuntimeError(f"Gate analítico {source} falhou (código {result.returncode}): {reason}")
    return json.loads(result.stdout.strip().splitlines()[-1])
