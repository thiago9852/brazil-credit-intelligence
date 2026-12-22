from unittest.mock import Mock

import pytest

from src.storage import publish_scr
from src.storage.publish_scr import transfer
from src.storage.azure_blob import BlobMissing, StorageError


def test_isolated_transfer_verifies_first_and_publishes_manifest_last(tmp_path):
    import hashlib
    from unittest.mock import call

    path = tmp_path / "part"
    path.write_bytes(b"partition")
    checksum = hashlib.sha256(b"partition").hexdigest()
    objects = {"bronze/part": (path, checksum)}
    manifests = {"bronze/manifests/snapshot": (path, checksum)}
    storage = Mock()
    storage.verify.side_effect = [BlobMissing("absent"), BlobMissing("absent")]
    storage.upload.return_value = checksum
    first = publish_scr.transfer_isolated(storage, objects, manifests, "test")
    assert [item["put"] for item in first] == [1, 1]
    assert storage.method_calls == [
        call.verify("test/bronze/part", expected_sha256=checksum),
        call.upload(path, "test/bronze/part", expected_sha256=checksum),
        call.verify("test/bronze/manifests/snapshot", expected_sha256=checksum),
        call.upload(path, "test/bronze/manifests/snapshot", expected_sha256=checksum),
    ]
    storage.reset_mock(side_effect=True)
    storage.verify.return_value = checksum
    second = publish_scr.transfer_isolated(storage, objects, manifests, "test")
    assert [item["put"] for item in second] == [0, 0]
    storage.upload.assert_not_called()
    storage.reset_mock(side_effect=True)
    storage.verify.side_effect = StorageError("conflito")
    with pytest.raises(StorageError, match="conflito"):
        publish_scr.transfer_isolated(storage, objects, manifests, "test")
    storage.upload.assert_not_called()


def test_manifest_plan_rejects_mismatched_lineage(tmp_path, monkeypatch):
    import hashlib
    import json

    bronze = tmp_path / "bronze.json"
    bronze.write_bytes(b"approved")
    digest = hashlib.sha256(bronze.read_bytes()).hexdigest()
    silver = tmp_path / "silver.json"
    silver.write_text(json.dumps({"bronze_manifest_sha256": digest, "competencies": {
        "202608": {"path": "wrong", "bronze_sha256": "different", "rows": 1},
    }}))
    monkeypatch.setattr(publish_scr, "manifest_entries", lambda _: {202608: {"sha256": "source", "rows": 1}})
    monkeypatch.setattr(publish_scr, "transform", lambda *_: (silver, 0))
    with pytest.raises(ValueError, match="Linhagem"):
        publish_scr.plan(tmp_path, [bronze])


def test_remote_manifests_are_last_and_revalidation_is_read_only(tmp_path):
    objects = {"bronze/a": (tmp_path / "a", "one"), "silver/b": (tmp_path / "b", "two")}
    manifests = {"bronze/manifests/m": (tmp_path / "m", "three")}
    storage = Mock()
    transfer(storage, objects, manifests, verify_only=False, workers=1)
    assert [call.args[1] for call in storage.upload.call_args_list] == [*objects, *manifests]
    storage.reset_mock()
    transfer(storage, objects, manifests, verify_only=True, workers=1)
    storage.upload.assert_not_called()
    assert [call.args[0] for call in storage.verify.call_args_list] == [*objects, *manifests]
    assert storage.verify.call_args.kwargs == {"expected_sha256": "three"}


def test_partial_upload_never_commits_and_retries_same_keys(tmp_path):
    objects = {"bronze/a": (tmp_path / "a", "one"), "silver/b": (tmp_path / "b", "two")}
    manifests = {"silver/manifests/m": (tmp_path / "m", "three")}
    storage = Mock()
    storage.upload.side_effect = [None, OSError("interrompido")]
    with pytest.raises(OSError):
        transfer(storage, objects, manifests, verify_only=False, workers=1)
    assert [call.args[1] for call in storage.upload.call_args_list] == list(objects)
    storage.reset_mock(side_effect=True)
    transfer(storage, objects, manifests, verify_only=False, workers=1)
    assert [call.args[1] for call in storage.upload.call_args_list] == [*objects, *manifests]
