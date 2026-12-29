-- The three best stocks of each of the last 12 months, against the index.
-- Daily returns are multiplied up, so a split inside the month does no harm.
with returns as (
    select
        symbol,
        date_trunc('month', trading_date)::date as month,
        exp(sum(ln(1 + daily_return::float8))) - 1 as return
    from warehouse.fct_daily_price
    group by symbol, date_trunc('month', trading_date)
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
    round((return * 100)::numeric, 1) as return_pct,
    round(((return - index_return) * 100)::numeric, 1) as points_above_index
from ranked
where place <= 3
    and month > (select max(month) from ranked) - interval '12 months'
order by month desc, place, symbol
