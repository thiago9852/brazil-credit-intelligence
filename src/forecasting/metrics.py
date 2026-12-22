"""Métricas na escala original e MASE por origem."""
from decimal import Decimal, localcontext

import pandas as pd


def mase_scale(train: pd.Series, period: int = 12) -> Decimal | None:
    if period < 1:
        raise ValueError("Período sazonal inválido")
    if len(train) <= period:
        return None
    current, previous = train.iloc[period:], train.iloc[:-period]
    with localcontext() as ctx:
        ctx.prec = 76
        scale = sum(abs(x - y) for x, y in zip(current, previous, strict=True)) / len(current)
    return scale or None


def summarize(predictions: pd.DataFrame) -> pd.DataFrame:
    rows = []
    masks = {"total": predictions, "antes de 2020": predictions.loc[predictions.origem < "2020-01"],
             "a partir de 2020": predictions.loc[predictions.origem >= "2020-01"]}
    for period, sample in masks.items():
        for name, model in sample.groupby("modelo", sort=True):
            for horizon, group in [("todos", model), *model.groupby("h", sort=True)]:
                valid = group.loc[group.status.eq("ok")]
                n = len(valid)
                with localcontext() as ctx:
                    ctx.prec = 76
                    scaled = [abs(e) / s for e, s in zip(valid.erro, valid.escala_mase, strict=True)
                              if pd.notna(s) and s > 0]
                    mae = sum(valid.erro_absoluto) / n if n else None
                    rmse = (sum(valid.erro_quadrático) / n).sqrt() if n else None
                    bias = sum(valid.erro) / n if n else None
                    mase = sum(scaled) / len(scaled) if scaled else None
                    score = (sum(valid.groupby("h").erro_absoluto.apply(lambda v: sum(v)/len(v))) /
                             valid.h.nunique()) if n == len(group) and horizon == "todos" else None
                rows.append({"modelo": name, "período": period, "h": horizon, "n": n,
                             "falhas": len(group)-n, "n_mase": len(scaled), "mae": mae,
                             "rmse": rmse, "mase": mase, "viés": bias, "escore_mae": score,
                             "ranking_elegível": n == len(group)})
    return pd.DataFrame(rows)
