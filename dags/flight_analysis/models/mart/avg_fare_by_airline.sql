{{ config(
    materialized='table',
    tags=['analysis'],
    description='Average fare by airline with fare statistics'
) }}

SELECT
    airline,
    COUNT(*) AS flight_count,
    ROUND(AVG(base_fare_bdt), 2) AS avg_base_fare_bdt,
    ROUND(AVG(tax_surcharge_bdt), 2) AS avg_tax_surcharge_bdt,
    ROUND(AVG(total_fare_bdt), 2) AS avg_total_fare_bdt,
    MIN(total_fare_bdt) AS min_fare_bdt,
    MAX(total_fare_bdt) AS max_fare_bdt,
    ROUND(STDDEV(total_fare_bdt), 2) AS fare_stddev_bdt
FROM {{ ref('fct_flight_prices_clean') }}
GROUP BY airline
ORDER BY avg_total_fare_bdt DESC