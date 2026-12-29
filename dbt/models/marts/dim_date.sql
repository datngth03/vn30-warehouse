with bounds as (
    select min(trading_date) as first_day, max(trading_date) as last_day
    from {{ ref('stg_valid_prices') }}
),

days as (
    select generate_series(first_day, last_day, interval '1 day')::date as calendar_date
    from bounds
),

-- Rows held back count too: a wrong price still shows the market was open.
-- A copy of the row before does not, unless stocks traded on that day.
sessions as (
    select distinct p.trading_date
    from {{ source('staging', 'daily_price') }} as p
    where p.symbol = '{{ var("index_symbol") }}'
        and not exists (
            select 1
            from {{ source('quality', 'issue') }} as i
            where i.rule = 'repeated_index'
                and i.source = p.source
                and i.trading_date = p.trading_date
                and not exists (
                    select 1
                    from {{ source('staging', 'daily_price') }} as stock
                    where stock.source = i.source
                        and stock.symbol <> i.symbol
                        and stock.trading_date = i.trading_date
                )
        )
)

select
    d.calendar_date,
    extract(year from d.calendar_date)::int as year,
    extract(quarter from d.calendar_date)::int as quarter,
    extract(month from d.calendar_date)::int as month,
    extract(isodow from d.calendar_date)::int as day_of_week,
    s.trading_date is not null as is_trading_session
from days as d
left join sessions as s on s.trading_date = d.calendar_date
