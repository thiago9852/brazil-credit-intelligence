"""Contratos HTTP com validação explícita das representações em query."""
import re
from datetime import date
from decimal import Decimal
from typing import Literal
from pydantic import BaseModel, ConfigDict, BeforeValidator, model_validator
from typing import Annotated


def horizon(value):
    if type(value) is int and 1 <= value <= 3:
        return value
    if isinstance(value,str) and re.fullmatch("[123]",value):
        return int(value)
    raise ValueError("Horizonte inválido")


def month(value):
    if isinstance(value,str) and re.fullmatch(r"[0-9]{4}-(0[1-9]|1[0-2])",value):
        return value
    raise ValueError("Competência inválida")


Horizon=Annotated[int,BeforeValidator(horizon)]
Month=Annotated[str,BeforeValidator(month)]


class Query(BaseModel):
    model_config=ConfigDict(extra="forbid")


class Interval(Query):
    start: Month
    end: Month

    @model_validator(mode="after")
    def bounds(self):
        if not "2007-03" <= self.start <= self.end <= "2026-10":
            raise ValueError("Intervalo fora da cobertura autorizada")
        return self


class ForecastQuery(Query):
    horizonte: Horizon


class EvaluationQuery(Query):
    modelo: Literal["hw_mul","naive","seasonal_naive"] | None=None
    horizonte: Horizon | None=None
    competencia: Month | None=None

    @model_validator(mode="after")
    def bounds(self):
        if self.competencia and not "2025-11" <= self.competencia <= "2026-10":
            raise ValueError("Competência fora da avaliação reservada")
        return self


class Forecast(BaseModel):
    serie: Literal[20539]
    modelo: Literal["hw_mul"]
    origem: Literal["2025-10"]
    alvo: Month
    horizonte: Horizon
    previsto: Decimal
    unidade: Literal["R$ milhões nominais"]
    uso: Literal["retrospective_univariate_revised_only"]
    prospectivo: Literal[False]=False
    versao: Literal["1"]="1"
    contrato: Literal[1]=1
    snapshot: str

    @model_validator(mode="after")
    def check_target(self):
        if self.alvo != {1:"2025-11",2:"2025-12",3:"2026-01"}[self.horizonte]:
            raise ValueError("Alvo fora do contrato retrospectivo")
        return self

class StockRow(BaseModel):
    series_code: Literal[20539,20540,20541,20542,20593]
    competence: date
    value: Decimal
    unit: str
    mom: Decimal | None
    yoy: Decimal | None
    share_of_total: Decimal | None


class Trace(BaseModel):
    fonte: Literal["SGS"]
    snapshot: str
    contrato: Literal[1]


class Residual(BaseModel):
    competence: date
    client_residual: Decimal | None
    resource_residual: Decimal | None


class CreditSummary(Trace):
    competencia: date
    unidade: str
    saldos: list[StockRow]
    reconciliacao: Residual | None


class CreditHistory(Trace):
    unidade: str
    observacoes: list[StockRow]


class Condition(BaseModel):
    series_code: Literal[21082,20714]
    competence: date
    value: Decimal
    unit: str
    indicador: str
    inicio: date
    n: int


class CreditConditions(Trace):
    indicadores: list[Condition]


class EvaluationRow(BaseModel):
    modelo: Literal["hw_mul","naive","seasonal_naive"]
    origem: Month
    alvo: Month
    h: Horizon
    observado: Decimal
    previsto: Decimal | None
    status: str


class Evaluation(BaseModel):
    contrato: Literal[1]
    snapshot: str
    tipo: str
    prospectivo: Literal[False]
    unidade: str
    previsoes: list[EvaluationRow]
