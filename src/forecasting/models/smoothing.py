"""Traditional Holt-Winters smoothers on fold-local normalized levels."""
from decimal import Decimal
from time import perf_counter
import warnings

import numpy as np
from statsmodels.tools.sm_exceptions import ConvergenceWarning
from statsmodels.tsa.holtwinters import ExponentialSmoothing


def fit(train, horizons, components, config, diagnostic):
    trend, damped, seasonal = components
    values = train.to_numpy(dtype=float)
    if not np.isfinite(values).all() or (seasonal == "mul" and (values <= 0).any()):
        raise ValueError("Treino incompatível com a configuração")
    scale = values[-1]
    if scale <= 0:
        raise ValueError("Escala de treino inválida")
    diagnostic.update(status="execution_failure", scale=float(scale))
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        start = perf_counter()
        try:
            result = ExponentialSmoothing(values / scale, trend=trend, damped_trend=damped,
                                          seasonal=seasonal, seasonal_periods=config["seasonal_period"] if seasonal else None,
                                          initialization_method=config["initialization"]).fit(
                                              optimized=True, method=config["optimizer"], use_brute=True)
        finally:
            diagnostic["fit_seconds"] = perf_counter() - start
            diagnostic["warnings"] = [{"category": w.category.__name__, "message": str(w.message)} for w in caught]
    optimizer = result.mle_retvals
    diagnostic["parameters"] = {
        key: np.where(np.isfinite(value), value, None).tolist()
        if np.asarray(value).dtype.kind in "fi" else np.asarray(value).tolist()
        for key, value in result.params.items()
    }
    diagnostic["optimizer_success"] = bool(optimizer.success)
    diagnostic["optimizer_message"] = str(optimizer.message)
    if not optimizer.success or any(issubclass(w.category, ConvergenceWarning) for w in caught):
        diagnostic["status"] = "convergence_failure"
        raise RuntimeError("Ajuste sem convergência")
    started = perf_counter()
    diagnostic["status"] = "invalid_prediction"
    forecast = np.asarray(result.forecast(max(horizons))) * scale
    diagnostic["forecast_seconds"] = perf_counter() - started
    if not np.isfinite(forecast).all() or (forecast <= 0).any():
        raise ValueError("Previsão inválida")
    diagnostic["status"] = "warning" if caught else "ok"
    return {h: Decimal(str(forecast[h-1])).quantize(Decimal("0.000000000001")) for h in horizons}
