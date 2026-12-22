"""Baselines determinísticos sobre o prefixo de treinamento."""
from collections.abc import Sequence
from decimal import Decimal

import pandas as pd


def naive(train: pd.Series, horizons: Sequence[int]) -> dict[int, Decimal]:
    if train.empty or any(h < 1 for h in horizons):
        raise ValueError("Histórico ou horizonte inválido")
    return dict.fromkeys(horizons, train.iloc[-1])


def seasonal_naive(train: pd.Series, horizons: Sequence[int], period: int = 12) -> dict[int, Decimal]:
    if period < 1 or len(train) < period or any(not 1 <= h <= period for h in horizons):
        raise ValueError("Histórico sazonal ou horizonte inválido")
    return {h: train.loc[train.index[-1] + h - period] for h in horizons}
