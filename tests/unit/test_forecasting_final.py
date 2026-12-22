from decimal import Decimal
import json
from pathlib import Path

import pandas as pd
import pytest

from src.forecasting.backtesting import evaluate
from src.forecasting.final_evaluation import calendar_final, compare, final_metrics, preflight
from src.forecasting.models.baselines import naive


def protocol():
    return json.loads(Path("analytics/forecasting_protocol.v1.json").read_bytes())


def series():
    index=pd.period_range("2007-03","2026-10",freq="M")
    return pd.Series([Decimal(i) for i in range(1,237)],index=index)


def test_final_calendar_and_fold_isolation():
    data=series()
    folds=calendar_final(data.index,protocol())
    assert folds.groupby("h").size().to_dict()=={1:12,2:11,3:10}
    assert folds.n_treino.min()==224 and folds.n_treino.max()==235
    assert folds.origem.min()==pd.Period("2025-10","M")
    assert folds.alvo.max()==pd.Period("2026-10","M")
    seen=[]
    def recorder(train,h):
        seen.append((train.index[-1],len(train),max(train)))
        assert train.index[-1] <= pd.Period("2026-09","M")
        return naive(train,h)
    rows,_=evaluate(data,folds,{"naive":recorder},12,"fixture")
    assert [length for _,length,_ in seen]==list(range(224,236))
    assert all(length==last for _,length,last in seen)
    assert rows.erro.tolist()==rows.h.tolist()
    with pytest.raises(ValueError):
        calendar_final(data.index[:-1],protocol())


def test_weighted_mae_mase_and_paired_failures():
    data=series()
    folds=calendar_final(data.index,protocol())
    models=dict(hw_mul=naive,naive=naive,seasonal_naive=naive)
    rows,_=evaluate(data,folds,models,12,"fixture")
    result=final_metrics(rows)
    total=result.loc[result.modelo.eq("hw_mul")&result.h.eq("todos")].iloc[0]
    assert total.escore_mae==2
    assert float(total.mae)==pytest.approx(64/33)
    assert float(total.rmse)==pytest.approx((146/33)**.5)
    assert float(total.mase)==pytest.approx(64/(33*12))
    assert compare(rows)[0]["empates"]==12
    altered=rows.copy()
    altered.loc[altered.modelo.eq("hw_mul")&altered.h.eq(3),"status"]="falha"
    subset=next(x for x in compare(altered) if x["h"]==3)
    assert subset["n"]==0 and subset["esperado"]==10 and subset["redução_mae_ponderado_pct"] is None
    assert not final_metrics(altered).loc[lambda d:d.modelo.eq("hw_mul")&d.h.eq("todos"),"ranking_elegível"].iat[0]
    pd.testing.assert_frame_equal(rows,evaluate(data,folds,models,12,"fixture")[0])


def test_contract_tampering_stops_before_loading_data(tmp_path):
    from src.forecasting.final_evaluation import SELECTION
    folder=tmp_path/"data/forecasting/v1/selection"/SELECTION
    folder.mkdir(parents=True)
    (folder/"seleção.json").write_text('{"model":"naive"}')
    with pytest.raises(ValueError,match="Contrato congelado"):
        preflight(tmp_path)
