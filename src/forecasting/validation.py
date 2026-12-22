"""Valida a janela e a política de uso da série oficial."""
from decimal import Decimal

import pandas as pd


def validate_development(frame: pd.DataFrame, config: dict) -> pd.Series:
    dev, reserved = config["development"], config["reserved"]
    expected = pd.period_range(dev["start"], dev["end"], freq="M")
    dates = pd.DatetimeIndex(frame["competence"])
    if (len(expected) != dev["count"] or len(frame) != dev["count"]
        or expected[-1] + 1 != pd.Period(reserved["start"], freq="M")
        or not dates.equals(expected.to_timestamp())):
        raise ValueError("Janela de desenvolvimento inválida")
    if (set(frame["unit"]) != {"R$ milhões"} or config["unit"] != "R$ milhões"
        or set(frame["usage"]) != {"retrospective_univariate_revised_only"}
        or config["usage"] != "retrospective_univariate_revised_only"
        or any(set(frame[c]) != {False} for c in ("point_in_time_eligible", "prospective_eligible"))):
        raise ValueError("Unidade ou elegibilidade inválida")
    if not all(isinstance(x, Decimal) and x.is_finite() and x > 0 for x in frame["value"]):
        raise ValueError("Saldos decimais válidos são obrigatórios")
    return pd.Series(frame["value"].to_numpy(), index=expected, name="saldo")
