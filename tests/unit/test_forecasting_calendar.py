import pandas as pd
import pytest

from src.forecasting.calendar import schedule


def test_expanding_development_schedules():
    months = pd.period_range("2007-03", "2025-10", freq="M")
    for stride, folds, covered in [(1, 102, 104), (3, 34, 102)]:
        result = schedule(months, 120, [1, 2, 3], stride, complete=True)
        assert result.fold.nunique() == folds
        assert result.alvo.nunique() == covered
        assert result.n_treino.min() == 120
        assert result.treino_fim.equals(result.origem)
        assert (result.alvo == result.origem + result.h).all()
        assert (result.treino_fim < result.alvo).all()
        assert result.alvo.max() <= months[-1]
        pd.testing.assert_frame_equal(result, schedule(months, 120, [1, 2, 3], stride, complete=True))


def test_rolling_final_origins_exclude_the_future():
    months = pd.period_range("2007-03", "2026-10", freq="M")
    result = schedule(months, 224, [1, 2, 3], 1, complete=False)
    assert result.groupby("h").size().to_dict() == {1: 12, 2: 11, 3: 10}
    assert result.origem.min() == pd.Period("2025-10")
    assert result.alvo.min() == pd.Period("2025-11")
    assert result.alvo.max() == pd.Period("2026-10")
    assert (result.alvo == result.origem + result.h).all()


def test_rejects_gap_and_duplicate():
    months = pd.period_range("2020-01", periods=10, freq="M")
    for invalid in [months.delete(2), months.insert(2, months[1]), months[::-1]]:
        with pytest.raises(ValueError, match="contínuo"):
            schedule(invalid, 4, [1, 2, 3], 1, complete=True)
