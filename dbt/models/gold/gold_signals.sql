-- GOLD: one row per MACD signal event.
--
-- This is the SQL counterpart of macd_screener.core.detect_signals. Crossovers
-- are sign changes between consecutive candles, so LAG() over the series is the
-- natural set-based expression (this is why signal detection lives in dbt while
-- the recursive EMA lives in the engines).
--
--   bullish  : (macd - signal) goes <= 0  ->  > 0
--   bearish  : (macd - signal) goes >= 0  ->  < 0
--   zero_up  :  macd           goes <= 0  ->  > 0
--   zero_down:  macd           goes >= 0  ->  < 0

{{ config(
    materialized="table",
    file_format=("iceberg" if target.type == "spark" else none),
) }}

-- Crossovers need both macd AND signal defined; the LAG runs over that window.
with cross_windowed as (
    select
        symbol, interval, open_time, close, macd, signal,
        macd - signal as diff,
        lag(macd - signal) over (
            partition by symbol, interval order by open_time
        ) as prev_diff
    from {{ ref('silver_candles_macd') }}
    where macd is not null and signal is not null
),

-- Zero-crosses depend on macd only (independent of the signal line), so they use
-- a wider window that includes candles where macd is defined but signal is not.
-- This matches macd_screener.core.detect_signals exactly.
zero_windowed as (
    select
        symbol, interval, open_time, close, macd, signal,
        lag(macd) over (
            partition by symbol, interval order by open_time
        ) as prev_macd
    from {{ ref('silver_candles_macd') }}
    where macd is not null
),

crossovers as (
    select symbol, interval, open_time, close, macd, signal,
           'bullish_crossover' as signal_type
    from cross_windowed where prev_diff <= 0 and diff > 0

    union all
    select symbol, interval, open_time, close, macd, signal,
           'bearish_crossover' as signal_type
    from cross_windowed where prev_diff >= 0 and diff < 0

    union all
    select symbol, interval, open_time, close, macd, signal,
           'zero_cross_up' as signal_type
    from zero_windowed where prev_macd <= 0 and macd > 0

    union all
    select symbol, interval, open_time, close, macd, signal,
           'zero_cross_down' as signal_type
    from zero_windowed where prev_macd >= 0 and macd < 0
)

select
    -- deterministic surrogate key -> idempotent signal identity (dedupe on replay)
    md5(symbol || '|' || cast(interval as string) || '|'
        || cast(open_time as string) || '|' || signal_type) as signal_id,
    symbol,
    interval,
    open_time,
    signal_type,
    close,
    macd,
    signal
from crossovers
