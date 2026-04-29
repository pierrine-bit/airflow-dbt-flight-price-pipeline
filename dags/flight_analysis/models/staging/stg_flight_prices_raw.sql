{{ config(
    materialized='view',
    tags=['staging'],
    description='Staging layer for raw flight prices data from MySQL'
) }}

SELECT
    -- MD5 surrogate key
    md5(
        concat_ws(
            '||',
            source,
            destination,
            departure_datetime
        )
    ) AS flight_id,

    airline,
    source,
    source_name,
    destination,
    destination_name,

    -- Cast timestamps
    CAST(departure_datetime AS TIMESTAMP) AS departure_datetime,
    CAST(arrival_datetime AS TIMESTAMP) AS arrival_datetime,

    -- Numeric conversions
    CAST(duration_hrs AS NUMERIC) AS duration_hrs,
    CAST(stopovers AS INTEGER) AS stopovers,

    aircraft_type,
    class,
    booking_source,

    CAST(base_fare_bdt AS NUMERIC) AS base_fare_bdt,
    CAST(tax_surcharge_bdt AS NUMERIC) AS tax_surcharge_bdt,
    CAST(total_fare_bdt AS NUMERIC) AS total_fare_bdt,

    seasonality,
    CAST(days_before_departure AS INTEGER) AS days_before_departure,

    loaded_at

FROM {{ source('flight_analytics', 'flight_prices_raw') }}
WHERE
    -- Basic data quality filters
    airline IS NOT NULL
    AND source IS NOT NULL
    AND destination IS NOT NULL
    AND departure_datetime IS NOT NULL
    AND base_fare_bdt IS NOT NULL
    AND tax_surcharge_bdt IS NOT NULL
    AND total_fare_bdt IS NOT NULL

