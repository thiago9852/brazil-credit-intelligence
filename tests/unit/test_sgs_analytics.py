from pathlib import Path

import pytest

from src.analytics import sgs_build


def test_catalog_separates_sgs_and_blocks_point_in_time():
    rows = {r["series_code"]: r for r in sgs_build.catalog().to_pylist()}
    assert len(rows) == 9
    assert rows[20539]["target"] == "conditional"
    assert all(r["point_in_time"] == "blocked" for r in rows.values())
    assert sgs_build.PROJECT.name == "dbt_sgs"


def test_sgs_rejects_modified_manifest(tmp_path):
    path = tmp_path / "silver" / "manifests" / f"{sgs_build.SILVER}.json"
    path.parent.mkdir(parents=True)
    path.write_bytes(b"{}")
    with pytest.raises(ValueError, match="SHA-256"):
        sgs_build.verified_source(tmp_path)


def test_sgs_source_matches_official_snapshot():
    root = Path("data/sgs")
    if not root.is_dir():
        pytest.skip("Snapshot oficial local não montado")
    verified = sgs_build.verified_source(root)
    assert verified.num_rows == 2549
    assert verified["available_at"].null_count == 2549
    assert len(set(verified["observation_version"].to_pylist())) == 2549
