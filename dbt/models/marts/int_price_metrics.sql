{{ config(
    materialized='incremental',
    incremental_strategy='append',
    pre_hook='{{ delete_rebuilt_rows() }}',
    indexes=[{'columns': ['source', 'symbol', 'trading_date'], 'unique': true}]
) }}
-- depends_on: {{ ref('int_rebuild_from') }}

-- Metrics are computed inside each source. One source may be adjusted for
-- dividends and the other not, so a return across the two would be false.
with prices as (
    select p.*
    from {{ ref('stg_valid_prices') }} as p
    {% if is_incremental() %}
    join {{ ref('int_rebuild_from') }} as r on r.symbol = p.symbol
    -- Also read the 20 sessions before, which the first rebuilt row needs.
    where p.trading_date >= coalesce(
        (
            select earlier.trading_date
            from {{ ref('stg_valid_prices') }} as earlier
            where earlier.source = p.source
                and earlier.symbol = p.symbol
                and earlier.trading_date < r.rebuild_from
            order by earlier.trading_date desc
            offset 19 limit 1
        ),
        '-infinity'
    )
    {% endif %}
),

-- A move beyond the daily limit is no market move but a split, a dividend or a
-- gap in the data. Its return stays empty, so it cannot pass for a real loss.
returns as (
    select
        p.*,
        lag(p.trading_date) over symbol_history as previous_session,
        case when i.rule is null
            then p.close / lag(p.close) over symbol_history - 1 end as daily_return
    from prices as p
    left join {{ source('quality', 'issue') }} as i
        on i.rule = 'price_limit_breach'
        and i.source = p.source
        and i.symbol = p.symbol
        and i.trading_date = p.trading_date
    window symbol_history as (partition by p.source, p.symbol order by p.trading_date)
),

metrics as (
    select
        source,
        symbol,
        trading_date,
        open,
        high,
        low,
        close,
        volume,
        previous_session,
        daily_return,
        -- Empty until 20 sessions exist: a shorter average would look like a real one.
        case when count(close) over last_20 = 20
            then avg(close) over last_20 end as ma20,
        case when count(close) over last_20 = 20 and count(daily_return) over last_20 >= 19
            then stddev_samp(daily_return) over last_20 end as volatility_20d
    from returns
    window last_20 as (
        partition by source, symbol order by trading_date
        rows between 19 preceding and current row
    )
)

select m.*
from metrics as m
{% if is_incremental() %}
join {{ ref('int_rebuild_from') }} as r
    on r.symbol = m.symbol and m.trading_date >= r.rebuild_from
{% endif %}
