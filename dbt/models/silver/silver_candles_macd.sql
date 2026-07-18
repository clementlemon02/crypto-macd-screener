-- SILVER: cleaned, de-duplicated candles with engine-computed indicators.
--
-- The recursive EMA/MACD math is done upstream in the engines (Polars/Spark) so
-- this layer only conforms types and enforces one row per natural key. Keeping
-- the maths out of SQL is deliberate: EMA is recursive and does not express
-- cleanly (or correctly) as a window function.

{{ config(materialized="view") }}

with deduped as (
    select
        symbol,
        cast(interval as integer)          as interval,
        cast(open_time as bigint)          as open_time,
        cast(close as double)              as close,
        cast(macd as double)               as macd,
        cast(signal as double)             as signal,
        cast(hist as double)               as hist,
        row_number() over (
            partition by symbol, interval, open_time
            order by open_time
        ) as rn
    from {{ source('silver', 'candles_macd') }}
)

select
    symbol,
    interval,
    open_time,
    close,
    macd,
    signal,
    hist
from deduped
where rn = 1
