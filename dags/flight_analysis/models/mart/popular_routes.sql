{{ config(
    materialized='table',
    tags=['analysis'],
    description='Most popular flight routes by booking count'
) }}

SELECT
    source,
    destination,
    route,
    COUNT(*) AS booking_count,
    ROUND(AVG(total_fare_bdt), 2) AS avg_total_fare_bdt
FROM {{ ref('fct_flight_prices_clean') }}
GROUP BY source, destination, route
ORDER BY booking_count DESC