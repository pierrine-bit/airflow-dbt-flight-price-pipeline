-- Test that required columns are not null
SELECT *
FROM {{ ref('fct_flight_prices_clean') }}
WHERE flight_id IS NULL
    OR airline IS NULL
    OR source IS NULL
    OR destination IS NULL
    OR base_fare_bdt IS NULL
    OR tax_surcharge_bdt IS NULL
    OR total_fare_bdt IS NULL
