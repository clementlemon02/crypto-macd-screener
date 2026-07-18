"""Streamlit screener dashboard.

Reads the serving tables from Timescale and renders:
  * a live screener table (latest MACD state + last signal per symbol),
  * a candlestick + MACD subplot for a selected symbol,
  * recent signal events.

Falls back to the local Parquet GOLD/SILVER (DuckDB) when no Timescale DSN is
set, so the dashboard runs against the batch output with zero infra.

Run: streamlit run serving/streamlit_app.py
"""

from __future__ import annotations

import os

import polars as pl
import streamlit as st

st.set_page_config(page_title="Crypto MACD Screener", layout="wide")


@st.cache_data(ttl=30)
def load_screener() -> pl.DataFrame:
    dsn = os.environ.get("TIMESCALE_DSN")
    if dsn:
        import psycopg

        with psycopg.connect(dsn) as conn:
            # LEFT JOIN so the screener still renders before any model is trained.
            # Showing model confidence beside the rule-based signal is the point:
            # it invites comparing the two rather than trusting either blindly.
            return pl.read_database(
                """
                SELECT s.*, m.proba_up AS model_p_up, m.horizon AS model_horizon
                FROM screener_latest s
                LEFT JOIN ml_predictions m
                  ON s.symbol = m.symbol AND s.interval = m.interval
                ORDER BY s.symbol
                """,
                conn,
            )
    # Local fallback: recompute the screener from Parquet with Polars (keeps the
    # serving image dependency-light — no duckdb needed).
    silver = os.environ.get("SILVER_PARQUET", "data/silver/candles_macd.parquet")
    df = (
        pl.read_parquet(silver)
        .filter(pl.col("macd").is_not_null() & pl.col("signal").is_not_null())
        .sort("open_time")
    )
    return (
        df.group_by("symbol", maintain_order=True)
        .tail(1)
        .with_columns(
            momentum=pl.when(pl.col("hist") >= 0).then(pl.lit("up")).otherwise(pl.lit("down"))
        )
        .select(
            "symbol",
            "interval",
            pl.col("open_time").alias("as_of_time"),
            "close",
            "macd",
            "signal",
            "hist",
            "momentum",
        )
        .sort("symbol")
    )


@st.cache_data(ttl=30)
def load_series(symbol: str) -> pl.DataFrame:
    silver = os.environ.get("SILVER_PARQUET", "data/silver/candles_macd.parquet")
    return (
        pl.read_parquet(silver)
        .filter((pl.col("symbol") == symbol) & pl.col("macd").is_not_null())
        .sort("open_time")
        .select("open_time", "close", "macd", "signal", "hist")
    )


st.title("📈 Crypto MACD Signal Screener")
st.caption("MACD(12,26,9) across the tracked universe — lakehouse analytics + Timescale serving.")

screener = load_screener()
st.subheader("Screener")
st.dataframe(screener.to_pandas(), use_container_width=True)

symbols = screener["symbol"].to_list()
if symbols:
    symbol = st.selectbox("Symbol", symbols)
    series = load_series(symbol)
    if not series.is_empty():
        import plotly.graph_objects as go
        from plotly.subplots import make_subplots

        fig = make_subplots(
            rows=2,
            cols=1,
            shared_xaxes=True,
            row_heights=[0.6, 0.4],
            vertical_spacing=0.05,
            subplot_titles=(f"{symbol} close", "MACD"),
        )
        x = series["open_time"].to_list()
        fig.add_trace(go.Scatter(x=x, y=series["close"].to_list(), name="close"), row=1, col=1)
        fig.add_trace(go.Scatter(x=x, y=series["macd"].to_list(), name="MACD"), row=2, col=1)
        fig.add_trace(go.Scatter(x=x, y=series["signal"].to_list(), name="signal"), row=2, col=1)
        fig.add_trace(go.Bar(x=x, y=series["hist"].to_list(), name="hist"), row=2, col=1)
        fig.update_layout(height=600, margin=dict(l=20, r=20, t=40, b=20))
        st.plotly_chart(fig, use_container_width=True)
