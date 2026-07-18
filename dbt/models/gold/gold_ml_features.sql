-- GOLD: per-candle ML feature table.
--
-- Two rules govern every column here:
--
-- 1. STRICTLY BACKWARD WINDOWS. Every frame is `rows between N preceding and
--    current row`, and every lookup is LAG, never LEAD. A feature that peeked
--    forward would leak the label and inflate offline metrics. This is enforced
--    by the prefix-invariance test in tests/test_ml_features.py: recomputing the
--    features over a truncated series must reproduce the overlapping rows
--    exactly, which is only true if nothing looks ahead.
--
-- 2. SCALE-FREE. BTC trades near 64,000 and ADA near 0.16, so a raw `macd`
--    column would mostly encode *which symbol* a row is, and the model would
--    learn symbol identity instead of market structure. Everything price-derived
--    is normalised by `close` (or expressed as a ratio / z-score).
--
-- Indicators come from SILVER; volume and high come from BRONZE, which is why
-- this joins both layers.

{{ config(
    materialized="table",
    file_format=("iceberg" if target.type == "spark" else none),
) }}

with base as (
    select
        s.symbol,
        s.interval,
        s.open_time,
        s.close,
        s.macd,
        s.signal,
        s.hist,
        b.high,
        b.volume
    from {{ ref('silver_candles_macd') }} s
    join {{ source('bronze', 'candles') }} b
        on s.symbol = b.symbol
       and s.interval = b.interval
       and s.open_time = b.open_time
    where s.macd is not null
      and s.signal is not null
),

enriched as (
    select
        symbol,
        interval,
        open_time,
        close,
        high,
        volume,
        -- scale-free indicator features
        macd / nullif(close, 0)                                    as macd_norm,
        signal / nullif(close, 0)                                  as signal_norm,
        hist / nullif(close, 0)                                    as hist_norm,
        (macd - signal) / nullif(close, 0)                         as macd_minus_signal_norm,
        -- trailing returns (backward only)
        close / nullif(lag(close, 1) over (
            partition by symbol, interval order by open_time), 0) - 1 as return_1,
        close / nullif(lag(close, 5) over (
            partition by symbol, interval order by open_time), 0) - 1 as return_5,
        close / nullif(lag(close, 10) over (
            partition by symbol, interval order by open_time), 0) - 1 as return_10,
        row_number() over (
            partition by symbol, interval order by open_time)      as rn,
        -- did a MACD crossover fire on this candle? (same rule as gold_signals)
        case
            when (macd - signal) > 0 and lag(macd - signal) over (
                partition by symbol, interval order by open_time) <= 0 then 1
            when (macd - signal) < 0 and lag(macd - signal) over (
                partition by symbol, interval order by open_time) >= 0 then 1
            else 0
        end                                                        as is_signal
    from base
)

select
    symbol,
    interval,
    open_time,
    close,
    macd_norm,
    signal_norm,
    hist_norm,
    macd_minus_signal_norm,
    return_1,
    return_5,
    return_10,
    -- momentum of the histogram: is the crossover gap widening or closing?
    hist_norm - lag(hist_norm) over (
        partition by symbol, interval order by open_time)          as hist_slope,
    -- realised volatility over the trailing 10 candles
    stddev_samp(return_1) over (
        partition by symbol, interval order by open_time
        rows between 9 preceding and current row)                  as volatility_10,
    -- how far below the trailing 20-candle high we are (<= 0)
    close / nullif(max(high) over (
        partition by symbol, interval order by open_time
        rows between 19 preceding and current row), 0) - 1         as dist_from_high_20,
    -- volume relative to its own trailing distribution (unitless)
    (volume - avg(volume) over (
        partition by symbol, interval order by open_time
        rows between 19 preceding and current row))
      / nullif(stddev_samp(volume) over (
        partition by symbol, interval order by open_time
        rows between 19 preceding and current row), 0)             as volume_z_20,
    -- candles elapsed since the last crossover (staleness of the signal)
    rn - max(case when is_signal = 1 then rn end) over (
        partition by symbol, interval order by open_time
        rows between unbounded preceding and current row)          as candles_since_signal
from enriched
