{{ config(
    materialized='table',
    tags=['analysis'],
    description='Comparison of average fares during peak and non-peak seasons'
) }}

SELECT
    season_type,
    COUNT(*) AS flight_count,
    ROUND(AVG(total_fare_bdt), 2) AS avg_total_fare_bdt,
    MIN(total_fare_bdt) AS min_fare_bdt,
    MAX(total_fare_bdt) AS max_fare_bdt
FROM {{ ref('fct_flight_prices_clean') }}
GROUP BY season_type
ORDER BY avg_total_fare_bdt DESC