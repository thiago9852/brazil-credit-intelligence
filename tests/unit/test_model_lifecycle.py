import json
from urllib.error import URLError

import pytest

from src.orchestration import model_lifecycle as lifecycle


@pytest.mark.parametrize("conf", [
    {"mode": "prospective"}, {"train": True}, {"snapshot": "../fixtures"},
    {"mode": "retrospective", "snapshot": "a" * 64}, {"mode": "changes", "snapshot": "a" * 64},
])
def test_policy_rejects_unauthorized_requests(conf):
    with pytest.raises(ValueError):
        lifecycle.parameters(conf)


def test_classifies_changes():
    assert lifecycle.classify({"2026-09": "1", "2026-10": "2"},
                              {"2026-10": "3", "2026-11": "4"}) == {
        "nova_competencia": ["2026-11"], "revisao": ["2026-10"],
        "competencia_removida": ["2026-09"],
    }


def test_receipt_idempotence_and_recovery(tmp_path):
    selection = lifecycle.parameters({"mode": "fixture"})
    failed = {"result": "operational_failure"}
    recovered = {"result": "evaluation_pending"}
    first = lifecycle.persist(tmp_path, "run", selection, {}, failed)
    assert lifecycle.persist(tmp_path, "run", selection, {}, failed) == first
    assert lifecycle.persist(tmp_path, "run", selection, {}, recovered) == first
    receipts = list((tmp_path / "fixtures").rglob("*.json"))
    assert {json.loads(p.read_bytes())["result"] for p in receipts} == {
        "operational_failure", "evaluation_pending",
    }
    assert len(receipts) == 2
    assert not (tmp_path / "official").exists()


@pytest.mark.parametrize("wrong", ["alias", "explicit"])
def test_registry_rejects_divergence(monkeypatch, wrong):
    monkeypatch.setattr(lifecycle.config, "RUN", "a" * 32)
    monkeypatch.setattr(lifecycle.config, "EXPERIMENT_ID", "17")

    def read(_base, path, _query):
        current = "alias" if path.endswith("/alias") else "explicit"
        return {"model_version": {"version": "2" if current == wrong else "1",
                                  "run_id": lifecycle.config.RUN}}
    monkeypatch.setattr(lifecycle, "get", read)
    with pytest.raises(ValueError, match="Versão ou alias"):
        lifecycle.registry("http://tracking:5000")


def test_api_unavailable(monkeypatch):
    def unavailable(*args):
        raise URLError("isolated fixture")
    monkeypatch.setattr(lifecycle, "get", unavailable)
    with pytest.raises(URLError):
        lifecycle.retrospective("http://credit-api:8000", {})


def test_corrupt_file_and_path_escape(tmp_path):
    folder = tmp_path / "snapshot"
    folder.mkdir()
    artifact = folder / "data.parquet"
    artifact.write_bytes(b"original")
    files = {artifact.name: lifecycle.digest(artifact)}
    lifecycle.verify_files(folder, files)
    artifact.write_bytes(b"corrupted")
    with pytest.raises(ValueError, match="Arquivo divergente"):
        lifecycle.verify_files(folder, files)
    outside = tmp_path / "outside"
    outside.write_bytes(b"fixture")
    with pytest.raises(ValueError, match="Arquivo divergente"):
        lifecycle.verify_files(folder, {"../outside": lifecycle.digest(outside)})


def test_recover_fixture_preserves_checkpoint_and_final(tmp_path):
    case = "isolated"
    with pytest.raises(ValueError, match="Checkpoint"):
        lifecycle.recovery_fixture(tmp_path, case, recover=True)
    identity = lifecycle.recovery_fixture(tmp_path, case, recover=False)
    checkpoint = tmp_path / case / "checkpoint.json"
    final = tmp_path / case / "final.json"
    original = checkpoint.read_bytes()
    assert not final.exists()
    assert lifecycle.finalize_fixture(tmp_path, case, identity) == identity
    first = final.read_bytes()
    assert lifecycle.finalize_fixture(tmp_path, case, identity) == identity
    assert final.read_bytes() == first
    assert checkpoint.read_bytes() == original
    checkpoint.write_bytes(b"corrupted fixture")
    with pytest.raises(ValueError, match="Checkpoint"):
        lifecycle.finalize_fixture(tmp_path, case, identity)
    assert final.read_bytes() == first
