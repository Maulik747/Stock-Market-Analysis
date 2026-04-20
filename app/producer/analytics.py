# backend/analytics.py
import pandas as pd

def compute_analytics(store: list[dict]) -> dict:
    if len(store) < 2:
        return {}
    df = pd.DataFrame(store)
    close = df["Close"]
    volume = df["Volume"]

    sma20 = close.rolling(20).mean().iloc[-1]
    sma50 = close.rolling(50).mean().iloc[-1]

    # RSI (14-period)
    delta = close.diff()
    gain  = delta.clip(lower=0).rolling(14).mean()
    loss  = (-delta.clip(upper=0)).rolling(14).mean()
    rs    = gain / loss
    rsi   = (100 - 100 / (1 + rs)).iloc[-1]

    # VWAP
    vwap = (close * volume).cumsum() / volume.cumsum()

    return {
        "sma20": round(float(sma20), 2) if pd.notna(sma20) else None,
        "sma50": round(float(sma50), 2) if pd.notna(sma50) else None,
        "rsi":   round(float(rsi),   2) if pd.notna(rsi)   else None,
        "vwap":  round(float(vwap.iloc[-1]), 2),
    }