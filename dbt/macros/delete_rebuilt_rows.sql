{# Clear the part of an incremental table that the model is about to write again.
   dbt runs this in the same transaction as the insert. #}
{% macro delete_rebuilt_rows() %}
    {% if is_incremental() %}
        delete from {{ this }} as t
        using {{ ref('int_rebuild_from') }} as r
        where t.symbol = r.symbol and t.trading_date >= r.rebuild_from
    {% endif %}
{% endmacro %}
