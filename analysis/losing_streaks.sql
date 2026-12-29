-- The longest run of falling sessions of each symbol ("gaps and islands").
-- Inside one run, the session number and the number among falling sessions grow
-- together, so their difference stays the same and identifies the run.
-- A session without a return, such as a split, ends the run.
with sessions as (
    select
        symbol,
        trading_date,
        daily_return,
        row_number() over (partition by symbol order by trading_date) as session_no
    from warehouse.fct_daily_price
),

falling as (
    select
        *,
        session_no - row_number() over (
            partition by symbol order by trading_date
        ) as run_id
    from sessions
    where daily_return < 0
),

runs as (
    select
        symbol,
        count(*) as falling_sessions,
        min(trading_date) as first_day,
        max(trading_date) as last_day,
        exp(sum(ln(1 + daily_return))) - 1 as total_return
    from falling
    group by symbol, run_id
),

ranked as (
    select
        *,
        row_number() over (
            partition by symbol order by falling_sessions desc, first_day
        ) as place
    from runs
)

select
    symbol,
    falling_sessions,
    first_day,
    last_day,
    round((total_return * 100)::numeric, 1) as total_return_pct
from ranked
where place = 1
order by falling_sessions desc, symbol
