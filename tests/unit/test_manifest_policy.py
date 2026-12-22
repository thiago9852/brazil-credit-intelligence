"""Política de autorização de manifestos Silver e isolamento do ambiente de testes."""

from datetime import date
import json
from pathlib import Path
from unittest.mock import patch

import pytest

pytest.importorskip("pandas")

from src.ingestion import bronze as scr_bronze  # noqa: E402
from src.orchestration import policy  # noqa: E402
from src.orchestration.fixtures import scr_rows  # noqa: E402
from src.orchestration.selection import Selection, select_fixture, select_incremental  # noqa: E402
from src.transformation import silver as scr_silver  # noqa: E402


def scr_input(root: Path, scenario: str = "baseline") -> tuple[Path, Path]:
    body = scr_bronze.json_bytes({"value": scr_rows(202609, scenario)})
    with patch("src.ingestion.scr.request_month", return_value=body):
        manifest = scr_bronze.ingest(root, "incremental", 202609, 202609, refresh=scenario != "baseline")
    return manifest, scr_silver.transform(root, manifest)[0]


@pytest.fixture
def clean_env(monkeypatch):
    for name in policy.load()[0]["environments"]["isolated_test"]["forbidden_variables"]:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.delenv("BCI_OFFICIAL_DATA", raising=False)


def test_fixture_authorization_is_test_scoped_and_pinned(tmp_path, clean_env):
    root = tmp_path / "fixtures" / "scr"
    bronze, silver = scr_input(root)
    selection = select_fixture("scr", root, bronze, silver)
    token = json.loads((root / "authorizations" / f"{selection.silver_hash}.json").read_bytes())
    assert token["environment"] == "isolated_test" and token["origin"] == "fixture"
    assert token["checks"] == dict.fromkeys(("integrity", "contract", "lineage", "quality"), "passed")
    assert token["publication"]["azure"] == "forbidden"
    assert Selection.from_list(selection.as_list()) == selection
    assert select_fixture("scr", root, bronze, silver) == selection  # reexecução idempotente
    silver.write_bytes(silver.read_bytes() + b" ")
    with pytest.raises(ValueError, match="Hash"):
        selection.verify(root, "scr")


def test_new_incremental_manifest_is_selected_and_old_preserved(tmp_path, clean_env):
    root = tmp_path / "fixtures" / "scr"
    first = select_fixture("scr", root, *scr_input(root))
    revised = select_fixture("scr", root, *scr_input(root, "revision"))
    assert revised.silver_hash != first.silver_hash
    first.verify(root, "scr")
    revised.verify(root, "scr")


def test_fixture_requires_isolated_root_and_no_azure_credentials(tmp_path, clean_env, monkeypatch):
    root = tmp_path / "plain"
    bronze, silver = scr_input(root)
    with pytest.raises(ValueError, match="fixtures"):
        select_fixture("scr", root, bronze, silver)
    isolated = tmp_path / "fixtures"
    monkeypatch.setenv("AZURE_CLIENT_ID", "x")
    with pytest.raises(ValueError, match="Credenciais Azure"):
        policy.check_isolation("isolated_test", isolated)
    monkeypatch.delenv("AZURE_CLIENT_ID")
    monkeypatch.setenv("BCI_OFFICIAL_DATA", str(tmp_path))
    with pytest.raises(ValueError, match="dados oficiais"):
        policy.check_isolation("isolated_test", isolated)


def test_official_environment_rejects_fixture_roots_and_origins(tmp_path, clean_env):
    root = tmp_path / "fixtures" / "scr"
    bronze, silver = scr_input(root)
    with pytest.raises(ValueError, match="fixtures"):
        select_incremental("scr", root, bronze, silver)
    with pytest.raises(ValueError, match="não autorizada"):
        policy.expected_document("scr", "fixture", "official", "a", "b")
    with pytest.raises(ValueError, match="não autorizada"):
        policy.expected_document("scr", "approved_incremental", "isolated_test", "a", "b")


def test_approved_incremental_requires_checks_and_keeps_publication_disabled(tmp_path, clean_env):
    root = tmp_path / "state"
    bronze, silver = scr_input(root)
    selection = select_incremental("scr", root, bronze, silver)
    document = selection.document()
    assert (document["environment"], document["publication"]["azure"]) == ("official", "disabled")
    other = tmp_path / "tampered"
    bronze2, silver2 = scr_input(other)
    parquet = next((other / "silver").rglob("credit.parquet"))
    parquet.write_bytes(parquet.read_bytes()[:-1] + b"\0")
    with pytest.raises(ValueError, match="Integridade"):
        select_incremental("scr", other, bronze2, silver2)
    assert not (other / "authorizations").exists()


def test_official_references_bypass_incremental_policy(tmp_path, clean_env, monkeypatch):
    root = tmp_path / "fixtures"
    bronze, silver = scr_input(root)
    monkeypatch.setattr(policy, "official_hashes", lambda: {policy.hashlib.sha256(silver.read_bytes()).hexdigest()})
    with pytest.raises(ValueError, match="Referência oficial"):
        select_fixture("scr", root, bronze, silver)


def test_publication_destination_is_restricted_to_isolated_prefixes(tmp_path, clean_env):
    root = tmp_path / "fixtures" / "scr"
    root.mkdir(parents=True)
    policy.check_destination("isolated_test", root, root / "analytics" / "published" / "x")
    policy.check_destination("isolated_test", root, root / "published")
    for target in (tmp_path / "published", root / "gold" / "scr" / "v1", root / ".." / "published"):
        with pytest.raises(ValueError, match="Destino de teste"):
            policy.check_destination("isolated_test", root, target)


def test_policy_cannot_promote_blocked_indicators(clean_env, monkeypatch):
    document, digest = policy.load()
    promoted = json.loads(json.dumps(document))
    promoted["sources"]["scr"]["eligibility"]["publishable"].append("carteira_total")
    monkeypatch.setattr(policy, "load", lambda: (promoted, digest))
    with pytest.raises(ValueError, match="Elegibilidade SCR"):
        policy.check_eligibility("scr")
    promoted["sources"]["sgs"]["eligibility"]["statuses"]["mart_sgs_forecast_dataset"] = "eligible"
    with pytest.raises(ValueError, match="Elegibilidade SGS"):
        policy.check_eligibility("sgs")
    policy_auto = json.loads(json.dumps(document))
    policy_auto["sources"]["sgs"]["eligibility"]["automatic_promotion"] = True
    monkeypatch.setattr(policy, "load", lambda: (policy_auto, digest))
    with pytest.raises(ValueError, match="Promoção automática"):
        policy.check_eligibility("sgs")


def test_sgs_fixture_authorization(tmp_path, clean_env):
    from src.ingestion import sgs
    from src.transformation import sgs as sgs_silver

    root = tmp_path / "fixtures" / "sgs"
    with patch("src.ingestion.sgs.request_month", return_value=b'[{"data":"01/01/2026","valor":"1.20"}]'):
        bronze = sgs.collect(root, date(2026, 10, 31), [20539], start_year=2026)
    silver = sgs_silver.transform(root, bronze)
    selection = select_fixture("sgs", root, bronze, silver)
    assert selection.document()["eligibility"]["point_in_time"] == "blocked"
    selection.verify(root, "sgs")


def test_state_root_must_be_absolute(monkeypatch):
    monkeypatch.setenv("SCR_AIRFLOW_DATA_DIR", "relative/state")
    with pytest.raises(ValueError, match="absoluto"):
        policy.state_root()
    monkeypatch.setenv("SCR_AIRFLOW_DATA_DIR", str(Path.cwd().resolve()))
    assert policy.state_root().is_absolute()
