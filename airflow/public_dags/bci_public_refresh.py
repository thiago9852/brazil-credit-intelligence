"""Ingestão pública por competência com saídas locais e disparo manual."""

from datetime import datetime, timedelta, timezone
import os
import subprocess

from airflow.sdk import Param, dag, get_current_context, task


@dag(
    schedule=None,
    catchup=False,
    start_date=datetime(2026, 9, 1, tzinfo=timezone.utc),
    max_active_runs=1,
    params={
        "start": Param("2026-09", type="string", pattern=r"^\d{4}-(0[1-9]|1[0-2])$"),
        "through": Param("2026-09", type="string", pattern=r"^\d{4}-(0[1-9]|1[0-2])$"),
    },
    tags=["bcb", "local"],
)
def bci_public_refresh():
    @task(execution_timeout=timedelta(minutes=25))
    def refresh_public_data():
        params = get_current_context()["params"]
        subprocess.run(
            [
                os.environ["BCI_ANALYTICS_PYTHON"], "-B", "-m", "src.orchestration.public_refresh",
                "--root", os.environ["BCI_PUBLIC_ROOT"], "--start", params["start"],
                "--through", params["through"],
            ],
            cwd="/opt/airflow/project",
            check=True,
            timeout=1200,
        )

    refresh_public_data()


bci_public_refresh()
