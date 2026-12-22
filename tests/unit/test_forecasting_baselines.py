from decimal import Decimal

import pandas as pd
import pytest

from src.forecasting.backtesting import evaluate
from src.forecasting.calendar import schedule
from src.forecasting.metrics import mase_scale, summarize
from src.forecasting.models.baselines import naive, seasonal_naive
from src.forecasting.validation import validate_development


def series():
    return pd.Series([Decimal(i) for i in range(1, 17)],
                     index=pd.period_range("2019-01", periods=16, freq="M"))


def test_baseline_formulas():
    train = series().iloc[:13]
    assert naive(train, [1, 2, 3]) == {1: 13, 2: 13, 3: 13}
    assert seasonal_naive(train, [1, 2, 3]) == {1: 2, 2: 3, 3: 4}
    with pytest.raises(ValueError):
        seasonal_naive(train, [13])


def test_alignment_metrics_and_reproducibility():
    data = series()
    folds = schedule(data.index, 13, [1, 2, 3], 1, complete=True)

    def model(train, horizons):
        assert train.index[-1] == data.index[12]
        assert len(train) == 13
        return naive(train, horizons)

    result, _ = evaluate(data, folds, {"naive": model}, 12, "id")
    assert result.observado.tolist() == [14, 15, 16]
    assert result.erro.tolist() == [1, 2, 3]
    assert not result.duplicated(["modelo", "origem", "h"]).any()
    pd.testing.assert_frame_equal(result, evaluate(data, folds, {"naive": model}, 12, "id")[0])
    summary = summarize(result)
    total = summary.loc[summary.h.eq("todos") & summary.período.eq("total")].iloc[0]
    assert total.mae == 2
    assert float(total.rmse) == pytest.approx((14 / 3)**0.5)
    assert float(total.mase) == pytest.approx(1 / 6)
    assert total.n_mase == 3


def test_invalid_mase_and_failure_rows():
    flat = series().map(lambda _: Decimal(1))
    assert mase_scale(flat) is None
    assert mase_scale(flat.iloc[:12]) is None
    folds = schedule(flat.index, 13, [1, 2, 3], 1, complete=True)

    def broken(train, horizons):
        raise RuntimeError("simulado")

    rows, _ = evaluate(flat, folds, {"broken": broken, "flat": naive}, 12, "id")
    assert len(rows) == 6
    summary = summarize(rows)
    assert summary.n_mase.eq(0).all()
    assert summary.mase.isna().all()
    assert not summary.loc[summary.modelo.eq("broken"), "ranking_elegível"].any()
    assert rows.loc[rows.modelo.eq("broken"), "tipo_falha"].eq("RuntimeError").all()


def test_rejects_invalid_calendar_and_reserved_value():
    data = series()
    folds = schedule(data.index, 13, [1, 2, 3], 1, complete=True)
    with pytest.raises(ValueError):
        evaluate(data, pd.concat([folds, folds]), {"naive": naive}, 12, "id")
    with pytest.raises(ValueError):
        evaluate(data.iloc[:-1], folds, {"naive": naive}, 12, "id")
    conf = {"development": {"start": "2019-01", "end": "2020-03", "count": 15},
            "reserved": {"start": "2020-04"}, "unit": "R$ milhões",
            "usage": "retrospective_univariate_revised_only"}
    frame = pd.DataFrame({"competence": data.index.to_timestamp(), "value": data.to_numpy(),
                          "unit": conf["unit"], "usage": conf["usage"],
                          "point_in_time_eligible": False, "prospective_eligible": False})
    assert len(validate_development(frame.iloc[:-1], conf)) == 15
    with pytest.raises(ValueError):
        validate_development(frame, conf)
