-- Test that fares are positive and total_fare equals base + tax
SELECT *
FROM {{ ref('fct_flight_prices_clean') }}
WHERE base_fare_bdt < 0
    OR tax_surcharge_bdt < 0
    OR total_fare_bdt < 0
    OR ABS(total_fare_bdt - (base_fare_bdt + tax_surcharge_bdt)) > 0.01  -- Allow for floating point rounding
