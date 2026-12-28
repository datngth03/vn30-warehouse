{{ config(
    materialized='incremental',
    incremental_strategy='append',
    pre_hook='{{ delete_rebuilt_rows() }}',
    indexes=[
        {'columns': ['symbol', 'trading_date'], 'unique': true},
        {'columns': ['trading_date']}
    ]
) }}
-- depends_on: {{ ref('int_rebuild_from') }}

-- Grain: one row per symbol and trading session.
-- The primary source wins; the secondary fills the sessions it does not have.
with chosen as (
    select distinct on (m.symbol, m.trading_date) m.*
    from {{ ref('int_price_metrics') }} as m
    {% if is_incremental() %}
    join {{ ref('int_rebuild_from') }} as r
        on r.symbol = m.symbol and m.trading_date >= r.rebuild_from
    {% endif %}
    order by m.symbol, m.trading_date, (m.source = '{{ var("primary_source") }}') desc
)

select
    d.symbol_key,
    c.symbol,
    c.trading_date,
    c.source as price_source,
    c.open,
    c.high,
    c.low,
    c.close,
    c.volume,
    c.close * c.volume as trade_value,
    c.daily_return,
    c.ma20,
    c.volatility_20d
from chosen as c
-- The version of the symbol that was valid on that day.
left join {{ ref('dim_symbol') }} as d
    on d.symbol = c.symbol
    and c.trading_date >= d.valid_from
    and (c.trading_date < d.valid_to or d.valid_to is null)
