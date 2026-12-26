{% set close_tolerance = 0.005 %}
{% set ratio_tolerance = 0.002 %}

-- Grain: one row per symbol and session, where both sources cover the period.
-- matched:        closes agree within 0.5%
-- adjusted_level: closes differ, but by the same ratio as a neighbouring
--                 session. That steady gap is what dividend or split
--                 adjustment in one source looks like.
-- mismatch:       a gap that appears on one session only: a wrong price
with a as (
    select * from {{ ref('int_price_metrics') }}
    where source = '{{ var("primary_source") }}'
),

b as (
    select * from {{ ref('int_price_metrics') }}
    where source = '{{ var("secondary_source") }}'
),

overlap as (
    select
        symbol,
        greatest(min(a.trading_date), min(b.trading_date)) as first_day,
        least(max(a.trading_date), max(b.trading_date)) as last_day
    from a
    join b using (symbol, trading_date)
    group by symbol
),

paired as (
    select
        symbol,
        trading_date,
        a.close as primary_close,
        b.close as secondary_close,
        a.close / b.close as ratio
    from a
    full join b using (symbol, trading_date)
),

neighbours as (
    -- Only sessions present in both sources, so a gap in one is stepped over.
    select
        symbol,
        trading_date,
        lag(ratio) over by_symbol as previous_ratio,
        lead(ratio) over by_symbol as next_ratio
    from paired
    where ratio is not null
    window by_symbol as (partition by symbol order by trading_date)
)

select
    p.symbol,
    p.trading_date,
    p.primary_close,
    p.secondary_close,
    p.ratio - 1 as close_diff,
    case
        when p.primary_close is null then 'only_in_secondary'
        when p.secondary_close is null then 'only_in_primary'
        when abs(p.ratio - 1) <= {{ close_tolerance }} then 'matched'
        when least(
            abs(p.ratio / n.previous_ratio - 1), abs(p.ratio / n.next_ratio - 1)
        ) <= {{ ratio_tolerance }} then 'adjusted_level'
        else 'mismatch'
    end as status
from paired as p
join overlap as o
    on o.symbol = p.symbol
    and p.trading_date between o.first_day and o.last_day
left join neighbours as n
    on n.symbol = p.symbol
    and n.trading_date = p.trading_date
