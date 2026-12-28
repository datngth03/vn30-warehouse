-- Slowly changing dimension, type 2: a new row each time a stock joins or leaves
-- the VN30. The old row stays, so a price from 2024 is still read with the
-- basket of 2024.
-- in_vn30 is empty before the basket history starts, because it is not known.
with symbols as (
    select distinct symbol, symbol = '{{ var("index_symbol") }}' as is_index
    from {{ ref('stg_valid_prices') }}
),

history as (
    select min(effective_date) as starts_on from {{ ref('basket_changes') }}
),

versions as (
    select symbol, is_index, date '1900-01-01' as valid_from, null::boolean as in_vn30
    from symbols

    union all

    -- Known not to be a member on the first day of the history.
    select s.symbol, s.is_index, h.starts_on, false
    from symbols as s
    cross join history as h
    where not s.is_index
        and not exists (
            select 1 from {{ ref('basket_changes') }} as c
            where c.symbol = s.symbol and c.effective_date = h.starts_on
        )

    union all

    select s.symbol, s.is_index, c.effective_date, c.action = 'add'
    from symbols as s
    join {{ ref('basket_changes') }} as c on c.symbol = s.symbol
)

select
    md5(symbol || '|' || valid_from) as symbol_key,
    symbol,
    is_index,
    in_vn30,
    valid_from,
    lead(valid_from) over (partition by symbol order by valid_from) as valid_to,
    lead(valid_from) over (partition by symbol order by valid_from) is null as is_current
from versions
