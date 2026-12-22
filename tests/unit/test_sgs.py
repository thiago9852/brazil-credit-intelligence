from datetime import date
from decimal import Decimal
import json

import pyarrow.parquet as pq
import pytest

from src.ingestion import sgs
from src.transformation.sgs import transform


def test_sgs_roundtrip_revision_and_recovery(tmp_path, monkeypatch):
    raw = [b'[{"data":"01/01/2026","valor":"1.2300"},{"data":"01/03/2026","valor":null}]',
           b'[{"data":"01/01/2026","valor":"1.2400"},{"data":"01/03/2026","valor":null}]']
    monkeypatch.setattr(sgs, "request_month", lambda url: raw[0])
    args = (tmp_path, date(2026, 3, 31), [20539])
    old = sgs.collect(*args, start_year=2026)
    assert sgs.collect(*args, start_year=2026) == old
    first = transform(tmp_path, old)
    assert transform(tmp_path, old) == first
    entry = json.loads(first.read_bytes())["series"]["20539"]
    rows = pq.read_table(tmp_path / entry["path"]).to_pylist()
    assert entry["gaps"] == ["2026-02"] and entry["nulls"] == 1
    assert rows[0]["original_value"] == "1.2300" and rows[0]["value"] == Decimal("1.23")
    assert rows[1]["value"] is None and all(r["available_at"] is None for r in rows)
    monkeypatch.setattr(sgs, "request_month", lambda url: raw[1])
    new = sgs.collect(*args, base=old, start_year=2026)
    assert new != old and sgs.collect(*args, base=new, start_year=2026) == new
    assert json.loads(new.read_bytes())["revisions"][0]["previous"] == "1.2300"
    assert transform(tmp_path, new) != first and first.is_file()
    assert len(list((tmp_path / "bronze/raw/20539/2026").glob("*.json"))) == 2


@pytest.mark.parametrize("payload", [
    b'{"error": "oops"}', b'[{"data":"01/01/2025","valor":"0"}]',
    b'[{"data":"01/01/2026","valor":"NaN"}]',
    b'[{"data":"01/01/2026","valor":"1"},{"data":"02/01/2026","valor":"2"}]',
])
def test_reject_bad_response(payload):
    with pytest.raises(ValueError):
        sgs.records(payload, date(2026, 1, 1), date(2026, 1, 31))


def test_invalid_body_quarantined_without_manifest(tmp_path, monkeypatch):
    monkeypatch.setattr(sgs, "request_month", lambda url: b"<html>retry</html>")
    with pytest.raises(ValueError, match="Resposta inválida"):
        sgs.collect(tmp_path, date(2026, 1, 31), [20539], start_year=2026)
    assert len(list(tmp_path.rglob("*.body"))) == 1
    assert not (tmp_path / "bronze/manifests").exists()
