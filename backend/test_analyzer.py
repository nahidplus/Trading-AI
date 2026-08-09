import pandas as pd
import pytest

from backend.core.analyzer import analyze_market


def market_frame():
    return pd.DataFrame({
        "close": [100.0] * 9 + [110.0],
        "volume": [10.0] * 9 + [20.0],
        "EMA7": [105.0] * 10,
        "EMA25": [100.0] * 10,
    })


def test_analyzer_accepts_scanner_signal_override():
    result = analyze_market(
        market_frame(),
        signal_override="LONG"
    )

    assert result["signal"]["signal"] == "LONG"
    assert result["signal"]["source"] == "scanner"
    assert result["trend"]["trend"] == "BULLISH"
    assert result["score"]["score"] == 80
    assert result["strength"]["status"] == "Moderate"
    assert result["confirmation"]["confirmed"] is True


def test_analyzer_rejects_unknown_signal_override():
    with pytest.raises(ValueError, match="Unsupported signal override"):
        analyze_market(
            market_frame(),
            signal_override="UP"
        )
