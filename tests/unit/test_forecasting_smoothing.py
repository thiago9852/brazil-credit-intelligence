from decimal import Decimal
from types import SimpleNamespace
import warnings

import numpy as np
import pandas as pd
import pytest
from statsmodels.tools.sm_exceptions import ConvergenceWarning

from src.forecasting.models import smoothing

CONFIG = {"seasonal_period": 12, "initialization": "estimated", "optimizer": "L-BFGS-B"}


def train():
    return pd.Series([Decimal(str(100 + i + 5*np.sin(i*np.pi/6))) for i in range(48)],
                     index=pd.period_range("2015-01",periods=48,freq="M"))


def test_fit_and_repeat():
    a, b = {}, {}
    x = smoothing.fit(train(),[1,2,3],["add",False,"add"],CONFIG,a)
    y = smoothing.fit(train(),[1,2,3],["add",False,"add"],CONFIG,b)
    assert list(x) == [1,2,3] and x == y
    assert a["optimizer_success"] and a["parameters"] == b["parameters"]


def test_multiplicative_positive():
    data = train()
    data.iloc[0] = Decimal(0)
    with pytest.raises(ValueError):
        smoothing.fit(data,[1,2,3],["add",False,"mul"],CONFIG,{})


@pytest.mark.parametrize("convergence", [True,False])
def test_invalid_outputs_and_warnings(monkeypatch,convergence):
    class Fake:
        def __init__(self, values, **kwargs):
            assert len(values) == 48

        def fit(self, **kwargs):
            if convergence:
                warnings.warn("simulado",ConvergenceWarning)
            return SimpleNamespace(mle_retvals=SimpleNamespace(success=not convergence,message="simulado"),
                                   params={}, forecast=lambda n: np.full(n,np.nan))

    monkeypatch.setattr(smoothing,"ExponentialSmoothing",Fake)
    report = {}
    with pytest.raises(RuntimeError if convergence else ValueError):
        smoothing.fit(train(),[1,2,3],["add",False,None],CONFIG,report)
    assert report["status"] == ("convergence_failure" if convergence else "invalid_prediction")
    assert bool(report["warnings"]) == convergence
