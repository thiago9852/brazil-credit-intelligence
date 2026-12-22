import hashlib
import json
from datetime import date
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src.analytics.build import exclusive
from src.analytics.silver_manifest import REFERENCES, SCHEMA, Reference, resolve
from src.validation.scr import BALANCE_FIELDS


@pytest.fixture
def selection(tmp_path, monkeypatch):
    bronze = "a" * 64
    relative = f"silver/scr/year=2020/month=01/v1-t1/{bronze}/credit.parquet"
    parquet = tmp_path / relative
    parquet.parent.mkdir(parents=True)
    value = Decimal("123456789012345678901234567890.12")
    row = dict.fromkeys(BALANCE_FIELDS, value)
    row.update(DATA_BASE=202001, CLIENTE="PF", ESTADO="SP", SUB_REGIAO="01",
               MODALIDADE="Veículos", RISCO="AA-C", OPERACOES=1, DATA=date(2020, 1, 1),
               ANO=2020, MES=1, CARTEIRA_A_VENCER=value, DIFERENCA_CARTEIRA=Decimal(0),
               RESIDUO_ACIMA_0_04=False)
    table = pa.Table.from_pylist([row], schema=SCHEMA.with_metadata({
        "schema_version": "1", "transform_version": "1", "bronze_sha256": bronze,
    }))
    pq.write_table(table, parquet, write_page_checksum=True)
    content = parquet.read_bytes()
    entry = {"path": relative, "bronze_sha256": bronze, "rows": 1, "bytes": len(content),
             "bronze_path": f"bronze/scr/year=2020/month=01/{bronze}.json",
             "sha256": hashlib.sha256(content).hexdigest(), "quality": {"residual_above_0_04": 0}}
    manifesto = tmp_path / f"silver/manifests/v1-t1-{bronze}.json"
    manifesto.parent.mkdir()

    def write():
        payload = json.dumps({"schema_version": "1", "transform_version": "1", "rows": 1,
                              "months": 1, "bronze_manifest_sha256": bronze,
                              "competencies": {"202001": entry}}).encode()
        manifesto.write_bytes(payload)
        monkeypatch.setitem(REFERENCES, "fixture", Reference(bronze, hashlib.sha256(payload).hexdigest(), 202001, 1))

    write()
    return manifesto, parquet, entry, write, value


def test_resolve_only_selected_revision(tmp_path, selection):
    _, parquet, _, _, value = selection
    revision = parquet.parent.parent / ("b" * 64)
    revision.mkdir()
    (revision / "credit.parquet").write_bytes(b"unselected")
    _, selected = resolve(tmp_path, "fixture")
    assert [part.path for part in selected] == [parquet]
    with pq.ParquetFile(parquet) as reader:
        assert reader.read()["CARTEIRA"][0].as_py() == value


@pytest.mark.parametrize("field", ["manifest", "parquet"])
def test_hash_mismatch(tmp_path, selection, field):
    manifesto, parquet, _, _, _ = selection
    path = manifesto if field == "manifest" else parquet
    path.write_bytes(path.read_bytes() + b" ")
    with pytest.raises(ValueError, match="SHA-256|Integridade"):
        resolve(tmp_path, "fixture")


@pytest.mark.parametrize("path", ["../credit.parquet", "silver/smoke/file.parquet",
                                 "silver/fixtures/file.parquet", "silver/quarantine/file.parquet"])
def test_unapproved_path(tmp_path, selection, path):
    _, _, entry, write, _ = selection
    entry["path"] = path
    write()
    with pytest.raises(ValueError, match="não autorizado"):
        resolve(tmp_path, "fixture")


def test_exclusive_lock(tmp_path):
    path = tmp_path / "credit.duckdb"
    with pytest.raises(ZeroDivisionError), exclusive(path):
        with pytest.raises(RuntimeError, match="reservada"), exclusive(path):
            pytest.fail("segundo escritor")
        raise ZeroDivisionError
    with exclusive(path):
        assert path.with_suffix(".lock").is_file()
    assert not path.with_suffix(".lock").exists()


def test_duckdb_reads_decimal_exactly(selection):
    duckdb = pytest.importorskip("duckdb")
    _, parquet, _, _, value = selection
    with duckdb.connect() as database:
        cursor = database.execute("select carteira, typeof(carteira) from read_parquet(?)", [str(parquet)])
        assert cursor.fetchone() == (value, "DECIMAL(34,2)")


def test_metric_publication_catalog():
    from src.analytics.metrics import publication_metrics

    allowed = publication_metrics()
    assert allowed == {
        "mart_data_coverage": ["coverage"],
        "mart_data_quality_monthly": ["reconciliation_alert_rate", "reconciliation_diagnostics"],
    }


def test_metric_approvals_require_all_conditions_and_cannot_release_blocked_metrics():
    from src.analytics.metrics import publication_metrics

    one = ("overdue_share", "universo_disjunto")
    assert "fct_credit_monthly" not in publication_metrics(approvals=[one])
    approved = publication_metrics(approvals=[
        one, ("overdue_share", "definicao_e_comparabilidade"), ("portfolio", "universo_disjunto")
    ])
    assert approved["fct_credit_monthly"] == ["overdue_share"]
