import importlib.util
from pathlib import Path

import pytest


@pytest.fixture
def dag_module():
    pytest.importorskip("airflow.sdk")
    path = Path("airflow/dags/scr_pipeline.py")
    if not path.is_file():
        path = Path("/opt/airflow/dags/scr_pipeline.py")
    spec = importlib.util.spec_from_file_location("scr_dag", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_airflow_graph_and_safe_defaults(dag_module):
    module = dag_module
    dag = module.dag
    assert dag.max_active_runs == 1
    assert dag.is_paused_upon_creation
    assert dag.params["environment"] == "fixture"
    assert dag.get_task("ingest_bronze").upstream_task_ids == {"prepare"}
    assert "ingest_bronze" in dag.get_task("transform_silver").upstream_task_ids
    assert "transform_silver" in dag.get_task("publish_verified").upstream_task_ids
    assert "publish_verified" in dag.get_task("record").upstream_task_ids
    assert "transform_silver" in dag.get_task("authorize").upstream_task_ids
    assert {"authorize", "publish_verified"} <= dag.get_task("gold_local").upstream_task_ids
    assert b'"value": []' in module.fixture_response("DataBase=202610)")


def test_explicit_backfill_and_live_gate(dag_module, monkeypatch, tmp_path):
    module = dag_module
    monkeypatch.setenv("SCR_AIRFLOW_DATA_DIR", str(tmp_path))
    monkeypatch.delenv("SCR_AIRFLOW_ALLOW_LIVE", raising=False)
    params = {"environment": "fixture", "mode": "backfill", "start": 202609,
              "end": 202609, "base": None, "refresh": False}
    monkeypatch.setattr(module, "get_current_context", lambda: {"params": params})
    prepare = module.dag.get_task("prepare").python_callable
    assert prepare()["start"] == 202609
    params["end"] = None
    with pytest.raises(ValueError, match="início e fim"):
        prepare()
    params["environment"] = "live"
    with pytest.raises(ValueError, match="autorização"):
        prepare()


def test_fixture_backfill_unavailable_blocks_manifest_and_recovers(dag_module, tmp_path):
    ingest = dag_module.dag.get_task("ingest_bronze").python_callable
    config = {"root": str(tmp_path), "environment": "fixture", "mode": "backfill",
              "base": None, "refresh": False, "start": 202609, "end": 202610}
    from src.validation.scr import EmptyResponse
    with pytest.raises(EmptyResponse):
        ingest(config)
    assert not list((tmp_path / "bronze/manifests").glob("*.json"))
    assert list((tmp_path / "bronze/quarantine").rglob("202610.json"))
    config["mode"] = "incremental"
    recovered = Path(ingest(config))
    assert '"unavailable": [' in recovered.read_text(encoding="utf-8")


def test_no_data_keeps_current_snapshot_without_publication(dag_module, tmp_path, monkeypatch):
    import json
    manifest = tmp_path / "consultation.json"
    manifest.write_text(json.dumps({"requested": [202611], "unavailable": [202611]}))
    monkeypatch.setattr(dag_module, "transform", lambda *_: pytest.fail("Silver não deve rodar"))
    monkeypatch.setattr(dag_module, "plan", lambda *_: pytest.fail("Azure não deve rodar"))
    path = str(manifest)
    assert dag_module.dag.get_task("transform_silver").python_callable({}, path) is None
    assert dag_module.dag.get_task("publish_verified").python_callable({}, path, None) == 0
