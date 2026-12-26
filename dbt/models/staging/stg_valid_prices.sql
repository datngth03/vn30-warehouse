-- Rows from the two configured sources that broke no 'error' rule.
select
    p.source,
    p.symbol,
    p.trading_date,
    p.open,
    p.high,
    p.low,
    p.close,
    p.volume
from {{ source('staging', 'daily_price') }} as p
where p.source in ('{{ var("primary_source") }}', '{{ var("secondary_source") }}')
    and not exists (
        select 1
        from {{ source('quality', 'issue') }} as i
        where i.severity = 'error'
            and i.source = p.source
            and i.symbol = p.symbol
            and i.trading_date = p.trading_date
    )
