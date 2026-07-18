-- Singular test: SILVER must have exactly one row per (symbol, interval, open_time).
-- Returns offending grains; dbt fails the test if any rows come back.
select
    symbol,
    interval,
    open_time,
    count(*) as n
from {{ ref('silver_candles_macd') }}
group by symbol, interval, open_time
having count(*) > 1
