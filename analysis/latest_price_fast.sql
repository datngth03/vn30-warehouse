-- Same result. Jumps to the newest row of each symbol through the index.
select d.symbol, newest.trading_date, newest.close
from warehouse.dim_symbol as d
cross join lateral (
    select f.trading_date, f.close
    from warehouse.fct_daily_price as f
    where f.symbol = d.symbol
    order by f.trading_date desc
    limit 1
) as newest
where d.is_current
order by d.symbol
