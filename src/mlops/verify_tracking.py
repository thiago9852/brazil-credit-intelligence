"""Verificação somente leitura do Tracking local, após a importação oficial."""
from pathlib import Path

from src.mlops.import_tracking import Tracking, prepare


def verify(client, plan):
    counts = {}
    for name in sorted({item["experiment"] for item in plan}):
        experiment = client.api("GET","experiments/get-by-name",params={"experiment_name":name})["experiment"]
        found = client.api("POST","runs/search",json={"experiment_ids":[experiment["experiment_id"]],
                                                       "run_view_type":"ALL"})
        expected = {item["tags"]["import_key"]:item for item in plan if item["experiment"]==name}
        assert not found.get("next_page_token")
        runs = found["runs"]
        assert len(runs)==len(expected)
        for run in runs:
            tags = {p["key"]:p["value"] for p in run["data"]["tags"]}
            item=expected.pop(tags["import_key"])
            assert run["info"]["status"]=="FINISHED"
            assert {m["key"]:m["value"] for m in run["data"].get("metrics",[])}==item["metrics"]
            assert {p["key"]:p["value"] for p in run["data"]["params"]}==item["params"]
            assert all(tags[k]==v for k,v in item["tags"].items())
        assert not expected
        counts[name]=len(runs)
    assert client.request("GET","/health").status_code==200
    page=client.request("GET","/")
    assert "mlflow" in page.text.lower()
    assert page.headers["X-Frame-Options"].upper()=="DENY"
    denied=client.session.get(client.uri+"/",headers={"Host":"invalid.example"},timeout=10)
    assert denied.status_code in (400,403)
    return counts


if __name__=="__main__":
    print(verify(Tracking(),prepare(Path.cwd())))
