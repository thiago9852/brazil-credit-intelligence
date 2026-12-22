import pandas as pd
import pytest
from src.mlops.retrospective import RetrospectiveModel


class Fitted:
    def forecast(self, n):
        return [1.25, 1.5, 1.75][:n]


def test_reconstruction_and_fixed_origin():
    model=RetrospectiveModel(Fitted(),100)
    out=model.predict(None,pd.DataFrame({"horizonte":[3,1,2]}))
    assert out.alvo.tolist()==["2026-01","2025-11","2025-12"]
    assert out.previsto.tolist()==[175,125,150]
    assert set(out.origem)=={"2025-10"}


@pytest.mark.parametrize("frame",[{"horizonte":[0]},{"horizonte":[4]},{"horizonte":[True]},
    {"horizonte":[1.0]},{"horizonte":["1"]},{"horizonte":[None]},
    {"horizonte":[1],"origem":["2026-11"]},{"horizonte":[]}])
def test_invalid_input(frame):
    with pytest.raises(ValueError):
        RetrospectiveModel(Fitted(),100).predict(None,pd.DataFrame(frame))


def test_integrity_rejects_changed_payload(tmp_path):
    import hashlib

    from src.forecasting.backtesting import canonical
    from src.mlops.package_model import files, validate

    model_file = tmp_path / "model.bin"
    model_file.write_bytes(b"fixture")
    identity = {"fixture": True}
    record = {"identity": identity, "id": hashlib.sha256(canonical(identity)).hexdigest(),
              "files": files(tmp_path)}
    (tmp_path / "integrity.json").write_bytes(canonical(record))
    assert validate(tmp_path, record) == record
    model_file.write_bytes(b"changed")
    with pytest.raises(ValueError, match="divergente"):
        validate(tmp_path, record)


def test_reproduction_rejects_wrong_forecast():
    from src.mlops.package_model import reproduce

    official = pd.DataFrame({"alvo": ["2025-11", "2025-12", "2026-01"], "previsto": [125, 150, 175]})
    reproduce(RetrospectiveModel(Fitted(), 100), official)
    with pytest.raises(AssertionError):
        reproduce(RetrospectiveModel(Fitted(), 101), official)
