from datetime import date
import json

import pytest

from src.orchestration import public_refresh as public


def test_nonempty_root_without_profile_is_refused(tmp_path):
    (tmp_path / "protected.txt").write_text("sentinel")
    with pytest.raises(ValueError, match="raiz vazia"):
        public.refresh(tmp_path, date(2026, 9, 1), date(2026, 9, 1))
    assert set(path.name for path in tmp_path.iterdir()) == {"protected.txt"}


def test_unavailable_competence_preserves_latest(tmp_path, monkeypatch):
    public.prepare_root(tmp_path)
    for source in ("scr", "sgs"):
        directory = tmp_path / source
        directory.mkdir()
        (directory / "bronze.json").touch()
    protected = json.dumps({
        "profile": public.PROFILE, "start": "2026-09", "through": "2026-09",
        "scr": {"bronze": "scr/bronze.json"}, "sgs": {"bronze": "sgs/bronze.json"},
    }).encode()
    pointer = tmp_path / "latest.json"
    pointer.write_bytes(protected)
    monkeypatch.setattr(public.bronze, "ingest", lambda root, *args, **kwargs: root / "bronze.json")
    monkeypatch.setattr(public, "manifest_entries", lambda _: {202609: {}})
    with pytest.raises(ValueError, match="SCR ainda não publicou"):
        public.refresh(tmp_path, date(2026, 9, 1), date(2026, 10, 1))
    assert pointer.read_bytes() == protected
    assert not (tmp_path / "refresh.lock").exists()
