-- The worst fall of each stock from an earlier peak, and how it ended.
-- Prices are not adjusted for splits, so a split counts as a fall. Check large
-- values against quality.issue (price_limit_breach) before using them.
with running as (
    select
        symbol,
        trading_date,
        close,
        max(close) over (
            partition by symbol order by trading_date
            rows between unbounded preceding and current row
        ) as peak
    from warehouse.fct_daily_price
    where symbol <> 'VNINDEX'
),

worst as (
    select distinct on (symbol)
        symbol,
        trading_date as low_date,
        close as low,
        peak,
        close / peak - 1 as drawdown
    from running
    order by symbol, close / peak
)

select
    w.symbol,
    round(w.drawdown * 100, 1) as drawdown_pct,
    w.low_date,
    recovery.trading_date as recovered_on
from worst as w
left join lateral (
    select f.trading_date
    from warehouse.fct_daily_price as f
    where f.symbol = w.symbol
        and f.trading_date > w.low_date
        and f.close >= w.peak
    order by f.trading_date
    limit 1
) as recovery on true
order by w.drawdown
