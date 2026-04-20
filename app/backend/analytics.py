# backend/analytics.py
import pandas as pd

def compute_analytics(store: list[dict]) -> dict:
    if len(store) < 2:
        return {}
    df = pd.DataFrame(store)

    print(df.head())  # Debug: check the structure of the DataFrame
    print(len(df))     # Debug: check the number of rows in the DataFrame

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
        "Open": round(float(df["Open"].iloc[-1]), 2),
        "High": round(float(df["High"].iloc[-1]), 2),
        "Low": round(float(df["Low"].iloc[-1]), 2),
        "Close": round(float(df["Close"].iloc[-1]), 2),
        "Volume": round(float(df["Volume"].iloc[-1]), 2),
        "timestamp": df["Date"].iloc[-1],
        "sma20": round(float(sma20), 2) if pd.notna(sma20) else None,
        "sma50": round(float(sma50), 2) if pd.notna(sma50) else None,
        "rsi":   round(float(rsi),   2) if pd.notna(rsi)   else None,
        "vwap":  round(float(vwap.iloc[-1]), 2),
    }