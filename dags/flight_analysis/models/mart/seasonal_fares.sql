{{ config(
    materialized='table',
    tags=['analysis'],
    description='Seasonal fare variation by seasonality category'
) }}

SELECT
    seasonality,
    COUNT(*) AS flight_count,
    ROUND(AVG(total_fare_bdt), 2) AS avg_total_fare_bdt,
    MIN(total_fare_bdt) AS min_fare_bdt,
    MAX(total_fare_bdt) AS max_fare_bdt
FROM {{ ref('fct_flight_prices_clean') }}
GROUP BY seasonality
ORDER BY avg_total_fare_bdt DESC