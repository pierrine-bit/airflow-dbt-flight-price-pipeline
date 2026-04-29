{{ config(
    materialized='table',
    tags=['analysis'],
    description='Booking count by airline'
) }}

SELECT
    airline,
    COUNT(*) AS booking_count
FROM {{ ref('fct_flight_prices_clean') }}
GROUP BY airline
ORDER BY booking_count DESC