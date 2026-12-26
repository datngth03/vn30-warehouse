select
    symbol,
    symbol = '{{ var("index_symbol") }}' as is_index,
    min(trading_date) as first_session,
    max(trading_date) as last_session
from {{ ref('stg_valid_prices') }}
group by symbol
