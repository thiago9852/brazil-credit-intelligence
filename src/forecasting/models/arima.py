"""Ajuste univariado SARIMAX em escala nominal normalizada por fold."""
from decimal import Decimal
from time import perf_counter
import warnings

import numpy as np
from statsmodels.stats.diagnostic import acorr_ljungbox
from statsmodels.tools.sm_exceptions import ConvergenceWarning
from statsmodels.tsa.stattools import acf
from statsmodels.tsa.statespace.sarimax import SARIMAX


def fit(train, horizons, specification, config, diagnostic, *, residuals=False):
    order, seasonal, trend = specification
    if trend not in {"n", "c"} or (trend == "c" and (order[1],seasonal[1]) != (1,0)):
        raise ValueError("Drift autorizado apenas com uma diferença regular")
    values = train.to_numpy(dtype=float)
    if not np.isfinite(values).all() or (values <= 0).any():
        raise ValueError("Série nominal inválida")
    scale = values[-1]
    diagnostic.update(status="execution_failure", scale=float(scale), specification=specification)
    start = perf_counter()
    with warnings.catch_warnings(record=True) as captured:
        warnings.simplefilter("always")
        try:
            model = SARIMAX(values/scale, order=tuple(order), seasonal_order=tuple(seasonal),
                            trend=trend, simple_differencing=False,
                            enforce_stationarity=True, enforce_invertibility=True)
            result = model.fit(method=config["optimizer"], maxiter=config["maxiter"],
                               disp=False, cov_type="none")
        except (np.linalg.LinAlgError, FloatingPointError, OverflowError):
            diagnostic["status"] = "numerical_failure"
            raise
        finally:
            diagnostic["fit_seconds"] = perf_counter()-start
            diagnostic["warnings"] = [{"category":w.category.__name__,"message":str(w.message)} for w in captured]
    info = result.mle_retvals
    diagnostic.update(converged=bool(info["converged"]), iterations=int(info.get("iterations",0)),
                      parameters=dict(zip(result.param_names,map(float,result.params),strict=True)),
                      aic=float(result.aic), bic=float(result.bic))
    if not np.isfinite([*result.params,result.aic,result.bic]).all():
        diagnostic["status"] = "numerical_failure"
        raise FloatingPointError("Diagnóstico numérico inválido")
    if not info["converged"] or any(issubclass(w.category,ConvergenceWarning) for w in captured):
        diagnostic["status"] = "convergence_failure"
        raise RuntimeError("O ajuste não convergiu")
    start = perf_counter()
    diagnostic["status"] = "invalid_prediction"
    forecasts = np.asarray(result.forecast(max(horizons))) * scale
    diagnostic["forecast_seconds"] = perf_counter()-start
    if not np.isfinite(forecasts).all() or (forecasts <= 0).any():
        raise ValueError("Previsão inválida")
    if residuals:
        burn = int(result.loglikelihood_burn)
        errors = np.asarray(result.resid)[burn:] * scale
        index = train.index[burn:]
        df = order[0]+order[2]+seasonal[0]+seasonal[2]
        lag = [k for k in (12,24) if df < k < len(errors)]
        lb = acorr_ljungbox(errors,lags=lag,model_df=df)
        diagnostic["residuals"] = {"burn":burn,"n":len(errors),"mean":float(errors.mean()),
                                   "dates":list(map(str,index)),"values":errors.tolist(),
                                   "acf":acf(errors,nlags=min(24,len(errors)-1)).tolist(),
                                   "ljung_box_df_adjustment":df,"ljung_box":lb.reset_index().to_dict("records")}
    diagnostic["status"] = "warning" if captured else "ok"
    return {h:Decimal(str(forecasts[h-1])).quantize(Decimal("0.000000000001")) for h in horizons}
