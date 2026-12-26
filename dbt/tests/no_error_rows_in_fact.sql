-- A row that broke an 'error' rule must never reach the fact table.
select f.symbol, f.trading_date, i.rule
from {{ ref('fct_daily_price') }} as f
join {{ source('quality', 'issue') }} as i
    on i.source = f.price_source
    and i.symbol = f.symbol
    and i.trading_date = f.trading_date
where i.severity = 'error'
