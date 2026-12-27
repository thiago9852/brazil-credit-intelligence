#!/usr/bin/env bash
set -euo pipefail

api=
scheduler=
processor=
migration=

signal_child() {
    local pid=$1
    if [[ -n "$pid" ]]; then
        kill -TERM "$pid" 2>/dev/null || true
    fi
}

wait_child() {
    local name=$1 pid=$2 status=0
    if [[ -n "$pid" ]]; then
        wait "$pid" || status=$?
        printf 'Airflow shutdown: %s exited with status %s\n' "$name" "$status"
    fi
}

shutdown() {
    trap '' TERM INT
    signal_child "$migration"
    signal_child "$scheduler"
    signal_child "$processor"
    wait_child migration "$migration"
    wait_child scheduler "$scheduler"
    wait_child dag-processor "$processor"
    # LocalExecutor may still need the execution API while the scheduler drains.
    signal_child "$api"
    wait_child api-server "$api"
}

trap 'shutdown; exit 0' TERM INT
test -n "${BCI_PUBLIC_AIRFLOW_UI_PASSWORD:?}"
umask 077
python - <<'PY'
import json
import os
from pathlib import Path

path = Path(os.environ["AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE"])
path.write_text(json.dumps({"bci": os.environ["BCI_PUBLIC_AIRFLOW_UI_PASSWORD"]}))
PY
unset BCI_PUBLIC_AIRFLOW_UI_PASSWORD

airflow db migrate &
migration=$!
wait "$migration"
migration=
airflow api-server --host 0.0.0.0 &
api=$!
airflow scheduler &
scheduler=$!
airflow dag-processor &
processor=$!

status=0
wait -n "$scheduler" "$processor" "$api" || status=$?
if (( status == 0 )); then
    status=1
fi
shutdown
exit "$status"
