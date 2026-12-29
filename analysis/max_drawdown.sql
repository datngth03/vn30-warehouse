-- The worst fall of each stock from an earlier peak, and how it ended.
-- Prices are not adjusted for splits, so this follows the returns instead: what
-- 1 VND put in on the first day has become. A split has no return and changes
-- nothing. Cash dividends below the price limit still count as a fall.
with growth as (
    select
        symbol,
        trading_date,
        exp(sum(ln(1 + coalesce(daily_return, 0)::float8)) over (
            partition by symbol order by trading_date
        )) as level
    from warehouse.fct_daily_price
    where symbol <> 'VNINDEX'
),

running as (
    select
        *,
        max(level) over (
            partition by symbol order by trading_date
            rows between unbounded preceding and current row
        ) as peak
    from growth
),

worst as (
    select distinct on (symbol)
        symbol,
        trading_date as low_date,
        peak,
        level / peak - 1 as drawdown
    from running
    order by symbol, level / peak, trading_date
)

select
    w.symbol,
    round((w.drawdown * 100)::numeric, 1) as drawdown_pct,
    w.low_date,
    recovery.recovered_on
from worst as w
left join lateral (
    select min(g.trading_date) as recovered_on
    from growth as g
    where g.symbol = w.symbol
        and g.trading_date > w.low_date
        and g.level >= w.peak * 0.999999  -- room for rounding
) as recovery on true
order by w.drawdown
