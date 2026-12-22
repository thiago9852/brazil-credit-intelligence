from decimal import Decimal
from types import SimpleNamespace
import warnings

import numpy as np
import pandas as pd
import pytest
from statsmodels.tools.sm_exceptions import ConvergenceWarning

from src.forecasting.backtesting import evaluate
from src.forecasting.calendar import schedule
from src.forecasting.models import arima

CONFIG = {"optimizer":"lbfgs","maxiter":100}


def data():
    return pd.Series([Decimal(str(100+2*i+np.sin(i*np.pi/6))) for i in range(54)],
                     index=pd.period_range("2015-01",periods=54,freq="M"))


def test_sarima_interface_and_repeat():
    train=data()
    spec=[[0,1,0],[1,0,0,12],"n"]
    a,b={},{}
    x=arima.fit(train,[1,2,3],spec,CONFIG,a,residuals=True)
    y=arima.fit(train,[1,2,3],spec,CONFIG,b,residuals=True)
    assert x==y and list(x)==[1,2,3]
    assert a["residuals"]["dates"][-1]==str(train.index[-1])


def test_drift_restriction():
    with pytest.raises(ValueError,match="Drift"):
        arima.fit(data(),[1,2,3],[[0,1,0],[0,1,0,12],"c"],CONFIG,{})


@pytest.mark.parametrize("case",["ok","convergence_failure","invalid_prediction","numerical_failure"])
def test_scale_failure_and_alignment(monkeypatch,case):
    train=data()
    folds=schedule(train.index,51,[1,2,3],1,complete=True)
    diag={}
    class Fake:
        def __init__(self,values,**kwargs):
            assert len(values)==51 and values[-1]==1
            assert kwargs["trend"]=="c" and kwargs["enforce_stationarity"] and kwargs["enforce_invertibility"]

        def fit(self,**kwargs):
            if case=="convergence_failure":
                warnings.warn("simulado",ConvergenceWarning)
            return SimpleNamespace(mle_retvals={"converged":case!="convergence_failure"},
                params=[np.nan if case=="numerical_failure" else 0],param_names=["intercept"],
                aic=1,bic=2,forecast=lambda h:np.full(h,np.nan if case=="invalid_prediction" else 1))

    monkeypatch.setattr(arima,"SARIMAX",Fake)
    result,_=evaluate(train,folds,{"A01":lambda window,h:arima.fit(window,h,[[0,1,0],[0,0,0,0],"c"],CONFIG,diag)},12,"fixture")
    assert diag["status"]==case
    assert result.alvo.tolist()==list(train.index[-3:])
    assert result.status.tolist()==["ok" if case=="ok" else "falha"]*3
    if case=="ok":
        assert all(float(value)==pytest.approx(float(train.iloc[50])) for value in result.previsto)
