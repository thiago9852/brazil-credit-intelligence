"""Smoke HTTP somente leitura contra a API local e os artefatos aprovados."""
from decimal import Decimal
from pathlib import Path
from time import perf_counter
import json
import hashlib
import os

import httpx

from src.api.config import PACKAGE
from src.forecasting.dataset import digest
from src.mlops.import_tracking import FINAL


def verify():
    baseline=Path("data/forecasting/v1/packages")/PACKAGE/"reproduction.json"
    references=json.loads(baseline.read_bytes(),parse_float=Decimal)
    times={}
    checksums={}
    differences=[]
    with httpx.Client(base_url=os.getenv("BCI_API_TEST_URL", "http://127.0.0.1:8000"), timeout=10,trust_env=False) as client:
        def get(path):
            start=perf_counter()
            response=client.get(path)
            response.raise_for_status()
            times[path]=round((perf_counter()-start)*1000,2)
            if "application/json" in response.headers.get("content-type", "") and "/portfolio?" not in path:
                canonical=json.dumps(response.json(),sort_keys=True,separators=(",",":"))
                checksums[path]=hashlib.sha256(canonical.encode()).hexdigest()
            return response

        for path in ("/health","/ready","/docs","/redoc","/openapi.json"):
            get(path)
        api="/api/v1"
        summary=get(api+"/credit/summary").json()
        assert summary["competencia"]=="2026-10-01"
        assert next(Decimal(r["value"]) for r in summary["saldos"] if r["series_code"]==20539)==7466155
        assert len(get(api+"/credit/history?start=2026-09&end=2026-10").json()["observacoes"])==10
        assert len(get(api+"/credit/conditions").json()["indicadores"])==2
        assert get(api+"/models/info").json()["versao"]=="1"
        metrics=get(api+"/models/metrics").json()["metricas"]["final"]
        grouped=next(r for r in metrics if r["modelo"]=="hw_mul" and r["h"]=="todos")
        assert Decimal(grouped["escore_mae"])!=Decimal(grouped["mae"])
        final_metrics=Path("data/forecasting/v1/final")/FINAL/"metricas.json"
        official=json.loads(final_metrics.read_bytes(),parse_float=Decimal)
        official_group=next(r for r in official if r["modelo"]=="hw_mul" and r["h"]=="todos")
        for field in ("escore_mae", "mae"):
            assert Decimal(grouped[field])==Decimal(official_group[field])
        assert len(get(api+"/forecast/evaluation").json()["previsoes"])==99
        for row in references:
            p=get(api+f"/forecast/portfolio?horizonte={row['horizonte']}").json()
            assert p["alvo"]==row["alvo"] and p["prospectivo"] is False
            differences.append(abs(Decimal(p["previsto"])-row["oficial"]))
            assert differences[-1]<=Decimal("0.000001")
        for query in ("horizonte=0","horizonte=4","horizonte=1.5","horizonte=nan",
                      "horizonte=1&origem=2027-01","horizonte=1&serie=20539",
                      "horizonte=1&prospectivo=true"):
            assert client.get(api+"/forecast/portfolio?"+query).status_code==422
        assert client.get("/health",headers={"Host":"invalid.example"}).status_code==400
    for line in Path("data/reports/orchestration-official-hashes.log").read_text(encoding="utf-8-sig").splitlines():
        checksum,path=line.split(maxsplit=1)
        assert digest(Path(path))==checksum
    return {"http_ms":times,"official_hashes":8,"forecasts":3,
            "max_abs_error":str(max(differences)),"response_sha256":checksums}


if __name__=="__main__":
    print(json.dumps(verify()))
