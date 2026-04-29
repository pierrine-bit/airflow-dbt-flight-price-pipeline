-- macros/validate_fares.sql
-- Reusable macro to validate flight fare data

{% macro validate_fares(fare_column, min_value=0, max_value=1000000) %}
    {{ fare_column }} IS NOT NULL
    AND {{ fare_column }} >= {{ min_value }}
    AND {{ fare_column }} <= {{ max_value }}
    AND {{ fare_column }} = ROUND({{ fare_column }}, 2)  -- Check for reasonable precision
{% endmacro %}


-- macros/get_latest_route_record.sql
-- Return only the most recent record for each route

{% macro get_latest_route_record(source_table, partition_cols, order_col) %}
    WITH ranked AS (
        SELECT
            *,
            ROW_NUMBER() OVER (
                PARTITION BY {{ partition_cols | join(', ') }}
                ORDER BY {{ order_col }} DESC
            ) as rn
        FROM {{ source_table }}
    )
    SELECT * FROM ranked WHERE rn = 1
{% endmacro %}
