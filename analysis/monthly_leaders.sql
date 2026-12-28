-- The three best stocks of each of the last 12 months, against the index.
with month_ends as (
    select distinct on (symbol, date_trunc('month', trading_date))
        symbol,
        date_trunc('month', trading_date)::date as month,
        close
    from warehouse.fct_daily_price
    order by symbol, date_trunc('month', trading_date), trading_date desc
),

returns as (
    select
        symbol,
        month,
        close / lag(close) over (partition by symbol order by month) - 1 as return
    from month_ends
),

ranked as (
    select
        s.month,
        s.symbol,
        s.return,
        i.return as index_return,
        rank() over (partition by s.month order by s.return desc) as place
    from returns as s
    left join returns as i on i.month = s.month and i.symbol = 'VNINDEX'
    where s.symbol <> 'VNINDEX' and s.return is not null
)

select
    month,
    place,
    symbol,
    round(return * 100, 1) as return_pct,
    round((return - index_return) * 100, 1) as points_above_index
from ranked
where place <= 3
    and month > (select max(month) from ranked) - interval '12 months'
order by month desc, place, symbol
