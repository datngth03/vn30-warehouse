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
with metrics as (
    select m.*, m.source = '{{ var("primary_source") }}' as is_primary
    from {{ ref('int_price_metrics') }} as m
    {% if is_incremental() %}
    join {{ ref('int_rebuild_from') }} as r
        on r.symbol = m.symbol and m.trading_date >= r.rebuild_from
    {% endif %}
),

chosen as (
    select distinct on (symbol, trading_date) *
    from metrics
    order by symbol, trading_date, is_primary desc
),

sessions as (
    select
        symbol,
        trading_date,
        lag(trading_date) over (partition by symbol order by trading_date) as session_before
    from {{ ref('int_price_metrics') }}
    group by symbol, trading_date
),

-- After a filled session, the return in the primary source covers two sessions and
-- would count the filled one twice. So a return must start at the session before,
-- whichever source had it. The secondary often has such a return; if not, it is empty.
returns as (
    select distinct on (m.symbol, m.trading_date) m.symbol, m.trading_date, m.daily_return
    from metrics as m
    join sessions as s
        on s.symbol = m.symbol
        and s.trading_date = m.trading_date
        and s.session_before = m.previous_session
    order by m.symbol, m.trading_date, m.is_primary desc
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
    r.daily_return,
    c.ma20,
    c.volatility_20d
from chosen as c
left join returns as r
    on r.symbol = c.symbol
    and r.trading_date = c.trading_date
-- The version of the symbol that was valid on that day.
left join {{ ref('dim_symbol') }} as d
    on d.symbol = c.symbol
    and c.trading_date >= d.valid_from
    and (c.trading_date < d.valid_to or d.valid_to is null)
