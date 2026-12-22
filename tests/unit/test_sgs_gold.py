import json
from datetime import date

import pytest

from src.analytics import sgs_gold as gold


def test_catalog_and_forecast_boundaries():
    gold.check_catalog()
    rows = [{"competence": date(i // 12, i % 12 + 1, 1), "unit": gold.POLICY["unit"],
             "value": 1, "available_at": None, "point_in_time_eligible": False,
             "prospective_eligible": False, "usage": gold.POLICY["usage"]}
            for i in range(2007 * 12 + 2, 2026 * 12 + 10)]
    gold.checked_forecast(rows)
    rows[-1]["prospective_eligible"] = True
    with pytest.raises(ValueError, match="restrições"):
        gold.checked_forecast(rows)


def test_block_ineligible_catalog(tmp_path, monkeypatch):
    path = tmp_path / "catalog.json"
    path.write_text(json.dumps({"source": "sgs", "version": 2, "products": {
        key: {"status": "eligible"} for key in gold.COUNTS}}))
    monkeypatch.setattr(gold, "CATALOG", path)
    with pytest.raises(ValueError, match="elegibilidade"):
        gold.check_catalog()


def test_staging_interruption_and_immutable_retry(tmp_path):
    destination = tmp_path / "release"
    interrupted = tmp_path / ".stage-orphan"
    interrupted.mkdir()
    (interrupted / "data.parquet").write_bytes(b"partial")
    assert not destination.exists()
    stage = tmp_path / ".stage-retry"
    stage.mkdir()
    product = stage / "data.parquet"
    product.write_bytes(b"complete")
    stable = {"snapshot_id": "test"}
    (stage / "manifest.json").write_text(json.dumps(
        {"stable": stable, "files": {"data.parquet": gold.sha(product)}}))
    gold.publish_release(stage, destination, stable)
    before = gold.sha(destination / "manifest.json")
    gold.publish_release(stage, destination, stable)
    assert gold.sha(destination / "manifest.json") == before
    (destination / "data.parquet").write_bytes(b"divergent")
    with pytest.raises(ValueError, match="divergente"):
        gold.publish_release(stage, destination, stable)
    assert (destination / "data.parquet").read_bytes() == b"divergent"
