"""Rotas versionadas sobre componentes verificados no startup."""
from decimal import Decimal
from typing import Annotated
import pandas as pd
from fastapi import APIRouter, HTTPException, Query, Request
from src.api.schemas import EvaluationQuery, Forecast, ForecastQuery, Interval, Query as Empty
from src.api import config as cfg
from src.api.schemas import CreditSummary, CreditHistory, CreditConditions, Evaluation

from fastapi.responses import JSONResponse
from fastapi.encoders import jsonable_encoder

def exact(value):
    return JSONResponse(jsonable_encoder(value,custom_encoder={Decimal:str}))

router=APIRouter(prefix="/api/v1")


def component(request,name):
    value=request.app.state.components.get(name)
    if value is None:
        raise HTTPException(503,"Dependência indisponível")
    return value


def context(data):
    return {"fonte":"SGS","snapshot":data["snapshot"],"contrato":1}


@router.get("/credit/summary",response_model=CreditSummary)
def summary(request:Request, query:Annotated[Empty,Query()]):
    data=component(request,"gold")
    date=max(r["competence"] for r in data["stock"])
    items=[r for r in data["stock"] if r["competence"]==date]
    residual=next((r for r in data["residual"] if r["competence"]==date),None)
    return CreditSummary.model_validate(context(data)|{"competencia":date,"unidade":"R$ milhões nominais",
                          "saldos":items,"reconciliacao":residual})


@router.get("/credit/history",response_model=CreditHistory)
def history(request:Request, query:Annotated[Interval,Query()]):
    data=component(request,"gold")
    items=[r for r in data["stock"] if query.start<=str(r["competence"])[:7]<=query.end]
    return CreditHistory.model_validate(context(data)|{"unidade":"R$ milhões nominais","observacoes":items})


@router.get("/credit/conditions",response_model=CreditConditions)
def conditions(request:Request, query:Annotated[Empty,Query()]):
    data=component(request,"gold")
    result=[]
    for code,label in ((21082,"Inadimplência oficial SGS: atraso superior a 90 dias"),(20714,"Taxa média de juros SGS")):
        rows=[r for r in data["conditions"] if r["series_code"]==code]
        if rows:
            result.append(max(rows,key=lambda r:r["competence"])|
                          {"indicador":label,"inicio":min(r["competence"] for r in rows),"n":len(rows)})
    return CreditConditions.model_validate(context(data)|{"indicadores":result})


@router.get("/models/info")
def info(request:Request, query:Annotated[Empty,Query()]):
    component(request,"model")
    contract=component(request,"experiments")["contract"]
    return {"contrato":1,"modelo":cfg.NAME,"versao":cfg.VERSION,"alias":cfg.ALIAS,"run":cfg.RUN,
            "pacote":cfg.PACKAGE,"origem":"2025-10","treino":contract["development"],
            "configuracao":contract["configuration"],"linhagem":contract["lineage"],
            "selecao":contract["selection"],"unidade":contract["unit"],"uso":contract["usage"],
            "prospectivo":False,"point_in_time_comprovado":False,"comparabilidade_uniforme_comprovada":False}


@router.get("/models/metrics")
def metrics(request:Request, query:Annotated[Empty,Query()]):
    data=component(request,"experiments")
    return exact({"contrato":1,"snapshot":data["contract"]["lineage"]["snapshot"],
            "natureza":{"5.1":"desenvolvimento","5.2":"desenvolvimento",
                        "5.3":"diagnóstico de configurações inelegíveis","final":"avaliação final histórica"},
            "definicoes":{"escore_mae":"mesmo peso por horizonte","mae":"mesmo peso por previsão"},
            "metricas":data["metrics"]})


@router.get("/forecast/portfolio",response_model=Forecast)
def forecast(request:Request, query:Annotated[ForecastQuery,Query()]):
    loaded=component(request,"model")
    data=component(request,"experiments")
    row=loaded.predict(pd.DataFrame({"horizonte":pd.Series([query.horizonte],dtype="int64")})).iloc[0].to_dict()
    return Forecast(**(row|{"previsto":Decimal(str(row["previsto"])),
                           "snapshot":data["contract"]["lineage"]["snapshot"]}))


@router.get("/forecast/evaluation",response_model=Evaluation)
def evaluation(request:Request, query:Annotated[EvaluationQuery,Query()]):
    data=component(request,"experiments")
    rows=[r for r in data["evaluation"] if (query.modelo is None or r["modelo"]==query.modelo)
          and (query.horizonte is None or r["h"]==query.horizonte)
          and (query.competencia is None or r["alvo"]==query.competencia)]
    return Evaluation.model_validate({"contrato":1,"snapshot":data["contract"]["lineage"]["snapshot"],"tipo":"avaliação final retrospectiva",
            "prospectivo":False,"unidade":"R$ milhões nominais","previsoes":rows})
