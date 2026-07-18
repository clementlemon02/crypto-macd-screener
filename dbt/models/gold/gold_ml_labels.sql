-- GOLD: per-candle forward-return labels, one row per (candle, horizon).
--
-- These are the ONLY place LEAD is allowed. Labels look into the future by
-- construction — that is what makes them labels — so they must never be joined
-- into the feature table or used as model inputs. The training set joins them on
-- (symbol, interval, open_time, horizon) at the very last step.
--
-- Same LEAD shape as lake/spark_backtest.py, deliberately: the backtest's
-- per-signal outcomes and these per-candle labels should agree wherever they
-- overlap, rather than being two competing definitions of "forward return".

{{ config(
    materialized="table",
    file_format=("iceberg" if target.type == "spark" else none),
) }}

with prices as (
    select
        symbol,
        interval,
        open_time,
        close,
        lead(close, 1) over (
            partition by symbol, interval order by open_time)  as close_h1,
        lead(close, 5) over (
            partition by symbol, interval order by open_time)  as close_h5,
        lead(close, 10) over (
            partition by symbol, interval order by open_time) as close_h10,
        lead(close, 20) over (
            partition by symbol, interval order by open_time) as close_h20
    from {{ ref('silver_candles_macd') }}
),

unpivoted as (
    select symbol, interval, open_time, close, 1 as horizon, close_h1 as exit_close
    from prices
    union all
    select symbol, interval, open_time, close, 5, close_h5 from prices
    union all
    select symbol, interval, open_time, close, 10, close_h10 from prices
    union all
    select symbol, interval, open_time, close, 20, close_h20 from prices
)

select
    symbol,
    interval,
    open_time,
    horizon,
    close                                        as entry_close,
    exit_close,
    exit_close / nullif(close, 0) - 1             as forward_return,
    case when exit_close > close then 1 else 0 end as label_up
from unpivoted
-- Candles near the end of a series have no future to look at; excluding them here
-- keeps unlabelled rows out of the training set rather than silently treating a
-- missing future as "down".
where exit_close is not null
