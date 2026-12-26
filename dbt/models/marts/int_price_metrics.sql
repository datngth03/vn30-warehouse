-- Metrics are computed inside each source. One source may be adjusted for
-- dividends and the other not, so a return across the two would be false.
with returns as (
    select
        *,
        close / lag(close) over symbol_history - 1 as daily_return
    from {{ ref('stg_valid_prices') }}
    window symbol_history as (partition by source, symbol order by trading_date)
)

select
    source,
    symbol,
    trading_date,
    open,
    high,
    low,
    close,
    volume,
    daily_return,
    -- Empty until 20 sessions exist: a shorter average would look like a real one.
    case when count(close) over last_20 = 20
        then avg(close) over last_20 end as ma20,
    case when count(daily_return) over last_20 = 20
        then stddev_samp(daily_return) over last_20 end as volatility_20d
from returns
window last_20 as (
    partition by source, symbol order by trading_date
    rows between 19 preceding and current row
)
