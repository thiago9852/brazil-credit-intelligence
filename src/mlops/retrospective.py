"""Interface retrospectiva do modelo empacotado."""
import mlflow.pyfunc
import numpy as np
import pandas as pd


class RetrospectiveModel(mlflow.pyfunc.PythonModel):
    def __init__(self, fitted, scale):
        self.fitted = fitted
        self.scale = scale

    def predict(self, context, model_input, params=None):
        if (params or not isinstance(model_input,pd.DataFrame)
            or list(model_input.columns)!=["horizonte"] or model_input.empty
            or not pd.api.types.is_integer_dtype(model_input.horizonte)
            or model_input.horizonte.isna().any()
            or not model_input.horizonte.between(1,3).all()):
            raise ValueError("Forneça somente horizontes inteiros de 1 a 3")
        h=model_input.horizonte.to_numpy()
        values=np.asarray(self.fitted.forecast(int(max(h))))*self.scale
        if not np.isfinite(values).all() or (values<=0).any():
            raise ValueError("Previsão inválida")
        return pd.DataFrame({"serie":20539,"modelo":"hw_mul","origem":"2025-10",
            "alvo":[str(pd.Period("2025-10","M")+int(k)) for k in h],"horizonte":h,
            "previsto":values[h-1],"unidade":"R$ milhões nominais",
            "uso":"retrospective_univariate_revised_only"})
