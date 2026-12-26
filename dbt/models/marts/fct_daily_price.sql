{{ config(indexes=[{'columns': ['symbol', 'trading_date'], 'unique': true}]) }}

-- Grain: one row per symbol and trading session.
-- The primary source wins; the secondary fills the sessions it does not have.
select distinct on (symbol, trading_date)
    symbol,
    trading_date,
    source as price_source,
    open,
    high,
    low,
    close,
    volume,
    close * volume as trade_value,
    daily_return,
    ma20,
    volatility_20d
from {{ ref('int_price_metrics') }}
order by symbol, trading_date, (source = '{{ var("primary_source") }}') desc
