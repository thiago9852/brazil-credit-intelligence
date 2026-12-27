import json
from contextlib import nullcontext
from unittest.mock import Mock

import pytest

from src.ingestion import bronze, scr
from src.validation.scr import BALANCE_FIELDS, EmptyResponse, InvalidResponse


def response(month, operations=1):
    return json.dumps({"value": [{
        **dict.fromkeys(BALANCE_FIELDS, 0),
        "DATA_BASE": month, "CLIENTE": "PF", "ESTADO": "SP", "SUB_REGIAO": "01",
        "MODALIDADE": "Habitacional", "RISCO": None, "OPERACOES": operations,
    }]}).encode()


def test_incremental_discovers_availability_and_reuses_manifest(tmp_path, monkeypatch):
    fetch = Mock(side_effect=[response(202601), b'{"value": []}', response(202603)])
    monkeypatch.setattr(scr, "request_month", fetch)
    initial = bronze.ingest(tmp_path, "incremental", 202601, 202603)
    data = json.loads(initial.read_bytes())
    assert data["unavailable"] == [202602]
    assert data["rows"] == 2
    assert set(data["competencies"]) == {"202601", "202603"}
    fetch.reset_mock(side_effect=True)
    fetch.return_value = response(202602)
    caught_up = bronze.ingest(tmp_path, "incremental", 202601, 202603, base=initial)
    fetch.assert_called_once()
    assert "DataBase=202602" in fetch.call_args.args[0]
    rerun = bronze.ingest(tmp_path, "incremental", 202601, 202603, base=caught_up)
    fetch.assert_called_once()
    assert bronze.manifest_entries(rerun.read_bytes()) == bronze.manifest_entries(caught_up.read_bytes())
    assert len(list((tmp_path / "bronze/scr").rglob("*.json"))) == 3


def test_backfill_revision_preserves_approved_bytes(tmp_path, monkeypatch):
    fetch = Mock(side_effect=[response(202601), response(202601, 2)])
    monkeypatch.setattr(scr, "request_month", fetch)
    original = bronze.ingest(tmp_path, "backfill", 202601, 202601)
    revision = bronze.ingest(tmp_path, "backfill", 202601, 202601, base=original, refresh=True)
    pinned = bronze.ingest(tmp_path, "backfill", 202601, 202601, base=original)
    old = bronze.manifest_entries(original.read_bytes())[202601]
    new = bronze.manifest_entries(revision.read_bytes())[202601]
    assert bronze.manifest_entries(pinned.read_bytes())[202601]["sha256"] == old["sha256"]
    assert (tmp_path / old["path"]).read_bytes() == response(202601)
    assert (tmp_path / new["path"]).read_bytes() == response(202601, 2)
    assert json.loads(revision.read_bytes())["revisions"]["202601"] == {
        "previous": old["sha256"], "current": new["sha256"],
    }


@pytest.mark.parametrize("invalid,error", [(b'{"value":[]}', EmptyResponse), (b'{"value":[],"@odata.count":1}', InvalidResponse), (response(202602, -1), InvalidResponse)])
def test_backfill_failure_leaves_no_published_manifest(tmp_path, monkeypatch, invalid, error):
    monkeypatch.setattr(scr, "request_month", Mock(side_effect=[response(202601), invalid]))
    with pytest.raises(error):
        bronze.ingest(tmp_path, "backfill", 202601, 202602)
    assert not list((tmp_path / "bronze/manifests").glob("*.json"))
    failure, = (tmp_path / "bronze/quarantine").rglob("202602.json")
    assert json.loads(failure.read_bytes())["error_type"] == error.__name__


def test_azure_manifest_written_last_and_only_for_approved_hash(tmp_path, monkeypatch):
    from src.storage.azure_blob import AzureBlobStorage

    monkeypatch.setattr(scr, "request_month", Mock(return_value=response(202601)))
    manifest = bronze.ingest(tmp_path, "backfill", 202601, 202601)
    plan = bronze.publication_plan(tmp_path, manifest)
    storage = Mock()
    connect = Mock(return_value=nullcontext(storage))
    monkeypatch.setattr(AzureBlobStorage, "from_env", connect)
    with pytest.raises(ValueError, match="aprovado"):
        bronze.publish(tmp_path, manifest, "other")
    connect.assert_not_called()
    storage.upload.side_effect = OSError("interrompido")
    with pytest.raises(OSError, match="interrompido"):
        bronze.publish(tmp_path, manifest, plan["manifest_sha256"])
    storage.upload.assert_called_once()
    assert storage.upload.call_args.args[1] in plan["hashes"]
    storage.reset_mock(side_effect=True)
    storage.upload.side_effect = None
    bronze.publish(tmp_path, manifest, plan["manifest_sha256"])
    assert storage.upload.call_count == plan["objects"] == 2
    assert storage.upload.call_args.args[1] == plan["manifest_blob"]
