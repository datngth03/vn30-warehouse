-- The first session to rebuild for each symbol that changed since the last build.
-- Averages and returns look back in time, never forward, so a corrected price
-- affects its own session and later ones only.
{% set last_build %}
    (select coalesce(max(data_as_of), '-infinity') from {{ source('ops', 'warehouse_build') }})
{% endset %}

with changes as (
    select symbol, trading_date, loaded_at as changed_at
    from {{ source('staging', 'daily_price') }}
    where source in ('{{ var("primary_source") }}', '{{ var("secondary_source") }}')

    union all

    -- A row can turn out to be wrong after it was already built.
    select symbol, trading_date, detected_at as changed_at
    from {{ source('quality', 'issue') }}
    where severity = 'error'
        and source in ('{{ var("primary_source") }}', '{{ var("secondary_source") }}')
)

select symbol, min(trading_date) as rebuild_from
from changes
{% if not flags.FULL_REFRESH %}
where changed_at > {{ last_build }}
{% endif %}
group by symbol
