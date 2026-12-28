{% set member = "not d.is_index and d.in_vn30 is not false" %}

-- Grain: one row per trading session.
-- Counts only stocks that were in the VN30 on that day. Before the basket
-- history starts, every stock counts.
select
    f.trading_date,
    max(f.close) filter (where d.is_index) as index_close,
    max(f.daily_return) filter (where d.is_index) as index_return,
    count(*) filter (where {{ member }}) as members,
    count(*) filter (where {{ member }} and f.daily_return > 0) as advancers,
    count(*) filter (where {{ member }} and f.daily_return < 0) as decliners,
    sum(f.trade_value) filter (where {{ member }}) as trade_value
from {{ ref('fct_daily_price') }} as f
join {{ ref('dim_symbol') }} as d using (symbol_key)
group by f.trading_date
