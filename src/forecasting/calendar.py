"""Construct expanding calendars without accessing target values."""

from collections.abc import Sequence

import pandas as pd


def schedule(
    calendar: pd.PeriodIndex, minimum_train: int, horizons: Sequence[int], stride: int,
    *, complete: bool,
) -> pd.DataFrame:
    """Return one row for each fold and horizon, with no target values."""
    if (calendar.empty or calendar.hasnans or calendar.freqstr != "M"
        or not calendar.equals(pd.period_range(calendar[0], periods=len(calendar), freq="M"))):
        raise ValueError("Calendário mensal deve ser contínuo, único e ordenado")
    if (not horizons or sorted(set(horizons)) != list(horizons) or min(horizons) < 1
        or not 0 < minimum_train < len(calendar) or stride < 1):
        raise ValueError("Configuração temporal inválida")
    stop = len(calendar) - (max(horizons) if complete else 1)
    rows = [
        (fold, calendar[0], origin, i + 1, origin, horizon, calendar[i + horizon])
        for fold, i in enumerate(range(minimum_train - 1, stop, stride), start=1)
        for origin in [calendar[i]]
        for horizon in horizons if i + horizon < len(calendar)
    ]
    if not rows:
        raise ValueError("Calendário insuficiente para os horizontes")
    return pd.DataFrame(rows, columns=["fold", "treino_início", "treino_fim", "n_treino",
                                       "origem", "h", "alvo"])
