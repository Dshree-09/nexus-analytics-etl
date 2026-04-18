{% macro generate_surrogate_key(field_list) %}
    {# Fallback if dbt_utils not available #}
    md5(
        {%- for field in field_list %}
            coalesce(cast({{ field }} as varchar), 'null')
            {%- if not loop.last %} || '|' || {% endif %}
        {%- endfor %}
    )
{% endmacro %}


{% macro get_current_timestamp() %}
    current_timestamp at time zone 'UTC'
{% endmacro %}


{% macro safe_divide(numerator, denominator, default=0) %}
    case
        when {{ denominator }} = 0 or {{ denominator }} is null
        then {{ default }}
        else {{ numerator }} / {{ denominator }}
    end
{% endmacro %}


{% macro date_to_sk(date_col) %}
    to_char({{ date_col }}, 'YYYYMMDD')::integer
{% endmacro %}


{% macro fiscal_year(date_col, offset_months=0) %}
    extract(year from {{ date_col }} + interval '{{ offset_months }} months')::smallint
{% endmacro %}


{% macro log_model_start() %}
    {{ log("Starting model: " ~ this.name ~ " at " ~ run_started_at, info=True) }}
{% endmacro %}


{#
  Macro: incremental_filter
  Adds an incremental WHERE clause based on a date column.
  Usage: {{ incremental_filter('order_date', lookback_days=3) }}
#}
{% macro incremental_filter(date_col, lookback_days=3) %}
    {% if is_incremental() %}
        and {{ date_col }} >= (
            select max({{ date_col }}) - interval '{{ lookback_days }} days'
            from {{ this }}
        )
    {% endif %}
{% endmacro %}


{#
  Macro: scd2_merge
  Closes out existing SCD2 records and inserts new ones.
#}
{% macro scd2_upsert(target, source, bk_cols, payload_cols) %}
    -- Expire changed records
    update {{ target }} tgt
    set
        expiry_date = current_date - 1,
        is_current  = false
    from {{ source }} src
    where
        {% for col in bk_cols %}
            tgt.{{ col }} = src.{{ col }}
            {% if not loop.last %} and {% endif %}
        {% endfor %}
        and tgt.is_current = true
        and (
            {% for col in payload_cols %}
                coalesce(tgt.{{ col }}::text, '') <> coalesce(src.{{ col }}::text, '')
                {% if not loop.last %} or {% endif %}
            {% endfor %}
        );

    -- Insert new / changed records
    insert into {{ target }}
    select src.*
    from {{ source }} src
    left join {{ target }} tgt
        on (
            {% for col in bk_cols %}
                tgt.{{ col }} = src.{{ col }}
                {% if not loop.last %} and {% endif %}
            {% endfor %}
            and tgt.is_current = true
        )
    where tgt.{{ bk_cols[0] }} is null;
{% endmacro %}
