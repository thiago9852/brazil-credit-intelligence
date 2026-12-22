import json

import pytest

from src.analytics import gold


def test_gold_contract_allows_only_the_two_reviewed_marts():
    assert gold.publication_metrics() == gold.PRODUCTS
    assert gold.PRODUCTS.keys() == gold.SCHEMAS.keys()


@pytest.mark.parametrize("change", ["status", "missing", "vars", "tag"])
def test_gold_rejects_incompatible_dbt_evidence(tmp_path, change):
    nodes = {f"model.{name}": {"resource_type": "model", "name": name,
                              "tags": ["publication_candidate"]} for name in gold.PRODUCTS}
    nodes.update({f"test.example_{i}": {"resource_type": "test"} for i in range(77)})
    variables = {"analytical_snapshot": "incremental"}
    results = {"metadata": {"invocation_id": "fixture"}, "args": {"vars": dict(variables)},
               "results": [{"unique_id": uid, "status": "pass" if uid.startswith("test.") else "success"}
                           for uid in nodes]}
    if change == "status":
        results["results"][-1]["status"] = "fail"
    elif change == "missing":
        results["results"].pop()
    elif change == "vars":
        results["args"]["vars"]["analytical_snapshot"] = "historical"
    else:
        nodes[next(iter(nodes))]["tags"].clear()
    (tmp_path / "manifest.json").write_text(json.dumps({"nodes": nodes, "metadata": {"invocation_id": "fixture"}}), encoding="utf-8")
    target = tmp_path / "run_results.json"
    target.write_text(json.dumps(results), encoding="utf-8")
    with pytest.raises(ValueError):
        gold.validate_dbt(tmp_path, variables)

def test_gold_rejects_other_dbt_invocation(tmp_path):
    (tmp_path / "manifest.json").write_text(
        json.dumps({"nodes": {}, "metadata": {"invocation_id": "old"}}), encoding="utf-8")
    (tmp_path / "run_results.json").write_text(
        json.dumps({"results": [], "args": {"vars": {}}, "metadata": {"invocation_id": "new"}}),
        encoding="utf-8")
    with pytest.raises(ValueError, match="Artefatos dbt"):
        gold.validate_dbt(tmp_path, {})
