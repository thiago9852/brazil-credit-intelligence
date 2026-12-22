from pathlib import Path
from urllib.error import URLError

import pytest

from src.monitoring import __main__ as cli, policy, services


@pytest.mark.parametrize(("critical", "expected"), [
    ("PASS", "WARNING"), ("FAIL", "FAIL"), ("NOT_CHECKED", "NOT_CHECKED"),
])
def test_policy(critical, expected):
    assert policy.consolidate([{"state": critical, "critical": True},
                               {"state": "WARNING", "critical": False}]) == expected


def test_report_is_immutable_and_sanitized(tmp_path, monkeypatch):
    monkeypatch.setattr(cli.data, "inspect", lambda _: {"fixture": True})
    monkeypatch.setattr(cli, "inspect_inputs", lambda *_: {"fixture": True})
    monkeypatch.setattr(cli, "metrics", lambda _: {})

    def failure(*_):
        raise URLError("sensitive fixture")

    monkeypatch.setattr(cli.services, "api", failure)
    result = cli.run(tmp_path, {"api"})
    assert result["result"] == "FAIL"
    dest = cli.save(tmp_path, result)
    payload = (dest / "report.json").read_bytes()
    assert b"sensitive fixture" not in payload
    assert cli.save(tmp_path, result) == dest
    assert (dest / "report.json").read_bytes() == payload
    monkeypatch.setattr(cli.services, "api", lambda _: {"fixture": True})
    recovered = cli.run(tmp_path, {"api"})
    assert cli.save(tmp_path, recovered) != dest
    assert recovered["result"] == "NOT_CHECKED"


def test_airflow_unavailable_is_not_healthy(monkeypatch):
    monkeypatch.setattr(services, "get", lambda *_: {
        "scheduler": {"status": "unhealthy"}, "metadatabase": {"status": "healthy"},
    })
    with pytest.raises(OSError):
        services.pipelines()
