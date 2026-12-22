import hashlib
import json

import pytest

from src.orchestration import local


def sgs_dag_path():
    from pathlib import Path

    path = Path("airflow/dags/sgs_pipeline.py")
    return path if path.is_file() else Path("/opt/airflow/dags/sgs_pipeline.py")


def test_gold_fixture_resume_and_conflict(tmp_path, monkeypatch):
    snapshot = tmp_path / "local" / "test"
    snapshot.mkdir(parents=True)
    blob = snapshot / "value.parquet"
    blob.write_bytes(b"bytes")
    manifest = snapshot / "publication-manifest.json"
    manifest.write_text('{"source":"sgs"}')
    monkeypatch.setattr(local, "verified_plan", lambda *_: (manifest, {blob.name: local.sha(blob)}))
    destination = tmp_path / "published"
    destination.mkdir()
    (destination / blob.name).write_bytes(b"bytes")
    assert local.publish_local(snapshot, "sgs", destination)["created"] == 1
    assert local.publish_local(snapshot, "sgs", destination)["created"] == 0
    (destination / blob.name).write_bytes(b"conflict")
    with pytest.raises(ValueError):
        local.publish_local(snapshot, "sgs", destination)


def test_unapproved_silver_stays_pending(tmp_path):
    file = tmp_path / "fixture.json"
    file.write_text("{}")
    assert local.resolve_gold("scr", tmp_path, tmp_path, "incremental", str(file)) == {
        "status": "awaiting_approved_silver", "silver": hashlib.sha256(b"{}").hexdigest()
    }
    assert local.resolve_gold("sgs", tmp_path, tmp_path, "official", str(file))["status"] == "awaiting_approved_silver"

def test_sgs_dag_is_manual_and_has_explicit_dependencies():
    import importlib.util
    from pathlib import Path

    pytest.importorskip("airflow.sdk")
    spec = importlib.util.spec_from_file_location("sgs_dag", sgs_dag_path())
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert module.dag.is_paused_upon_creation
    assert module.dag.max_active_runs == 1
    assert "silver" in module.dag.get_task("authorize").upstream_task_ids
    assert "authorize" in module.dag.get_task("gold").upstream_task_ids
    assert "gold" in module.dag.get_task("publish").upstream_task_ids

def test_local_failure_before_manifest_can_resume(tmp_path, monkeypatch):
    snapshot = tmp_path / "local"
    snapshot.mkdir()
    marker = snapshot / "publication-manifest.json"
    marker.write_text("{}")
    files = {"one.parquet": b"one", "two.parquet": b"two"}
    for name, body in files.items():
        (snapshot / name).write_bytes(body)
    verified = {name: local.sha(snapshot / name) for name in files}
    monkeypatch.setattr(local, "verified_plan", lambda *_: (marker, verified))
    write = local.write_once
    def interrupt(path, body):
        if path.name == "two.parquet":
            raise OSError("interrupção simulada")
        write(path, body)
    destination = tmp_path / "published"
    with monkeypatch.context() as patch:
        patch.setattr(local, "write_once", interrupt)
        with pytest.raises(OSError):
            local.publish_local(snapshot, "sgs", destination)
    assert not (destination / "manifest.json").exists()
    assert local.publish_local(snapshot, "sgs", destination)["reused"] == 1

def test_sgs_fixture_lifecycle(tmp_path):
    import importlib.util
    from pathlib import Path

    pytest.importorskip("airflow.sdk")
    spec = importlib.util.spec_from_file_location("sgs_fixture_dag", sgs_dag_path())
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    bronze = module.dag.get_task("bronze").python_callable
    silver = module.dag.get_task("silver").python_callable
    config = {"fixture": True, "mode": "incremental", "state": str(tmp_path),
              "through": "2026-10-31", "scenario": "baseline"}
    first = bronze(config)
    assert first["status"] == "updated"
    old_silver = silver(config, first)
    assert bronze(config)["status"] == "unchanged"
    config["scenario"] = "revision"
    revised = bronze(config)
    assert revised["status"] == "revised" and silver(config, revised) != old_silver
    config["scenario"] = "empty"
    assert silver(config, bronze(config)) is None
    config["scenario"] = "invalid"
    with pytest.raises(ValueError):
        bronze(config)

def test_subprocess_failure_does_not_return_a_publication_plan(monkeypatch, tmp_path):
    from types import SimpleNamespace
    from src.orchestration import airflow_tasks

    monkeypatch.setattr(airflow_tasks.subprocess, "run",
                        lambda *a, **k: SimpleNamespace(returncode=1, stdout=""))
    with pytest.raises(RuntimeError, match="Gate analítico"):
        airflow_tasks.execute("sgs", tmp_path, tmp_path, "official")
