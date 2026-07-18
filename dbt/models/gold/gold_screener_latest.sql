-- GOLD serving mart: the screener view — latest state per (symbol, interval).
--
-- This is what the Dagster "publish" asset pushes to Timescale and the Streamlit
-- dashboard renders: current MACD/signal/histogram plus the most recent signal
-- event and how many candles ago it fired.

{{ config(
    materialized="table",
    file_format=("iceberg" if target.type == "spark" else none),
) }}

with latest_candle as (
    select *
    from (
        select
            *,
            row_number() over (
                partition by symbol, interval order by open_time desc
            ) as rn
        from {{ ref('silver_candles_macd') }}
        where macd is not null and signal is not null
    ) t
    where rn = 1
),

latest_signal as (
    select *
    from (
        select
            symbol, interval, open_time as signal_time, signal_type,
            row_number() over (
                partition by symbol, interval order by open_time desc
            ) as rn
        from {{ ref('gold_signals') }}
    ) t
    where rn = 1
)

select
    c.symbol,
    c.interval,
    c.open_time                              as as_of_time,
    c.close,
    c.macd,
    c.signal,
    c.hist,
    case when c.hist >= 0 then 'up' else 'down' end as momentum,
    s.signal_type                            as last_signal_type,
    s.signal_time                            as last_signal_time
from latest_candle c
left join latest_signal s
    on c.symbol = s.symbol and c.interval = s.interval
