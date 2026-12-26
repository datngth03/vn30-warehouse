-- Grain: one row per trading session.
select
    trading_date,
    max(close) filter (where symbol = '{{ var("index_symbol") }}') as index_close,
    max(daily_return) filter (where symbol = '{{ var("index_symbol") }}') as index_return,
    count(*) filter (where symbol <> '{{ var("index_symbol") }}' and daily_return > 0) as advancers,
    count(*) filter (where symbol <> '{{ var("index_symbol") }}' and daily_return < 0) as decliners,
    sum(trade_value) filter (where symbol <> '{{ var("index_symbol") }}') as trade_value
from {{ ref('fct_daily_price') }}
group by trading_date
