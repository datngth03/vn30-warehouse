with bounds as (
    select min(trading_date) as first_day, max(trading_date) as last_day
    from {{ ref('stg_valid_prices') }}
),

days as (
    select generate_series(first_day, last_day, interval '1 day')::date as calendar_date
    from bounds
),

-- Rows held back count too: a wrong price still shows the market was open.
sessions as (
    select distinct trading_date
    from {{ source('staging', 'daily_price') }}
    where symbol = '{{ var("index_symbol") }}'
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
