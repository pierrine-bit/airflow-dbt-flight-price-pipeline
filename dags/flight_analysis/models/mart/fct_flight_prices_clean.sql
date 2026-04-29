-- depends_on: {{ ref('stg_flight_prices_raw') }}

{{ config(
    materialized='table',
    tags=['validated', 'core'],
    description='Validated and cleaned flight prices data with business logic applied'
) }}

WITH staging AS (
    SELECT * FROM {{ ref('stg_flight_prices_raw') }}
),

validated AS (
    SELECT
        flight_id,
        airline,
        source,
        destination,
        departure_datetime,
        base_fare_bdt,
        tax_surcharge_bdt,
        base_fare_bdt + tax_surcharge_bdt AS total_fare_bdt,
        seasonality,

        CASE
            WHEN seasonality IN ('Eid', 'Winter Holidays') THEN 'Peak'
            ELSE 'Non-Peak'
        END AS season_type,

        source || ' → ' || destination AS route,

        loaded_at,
        CURRENT_TIMESTAMP AS validated_at
    FROM staging
    WHERE airline IS NOT NULL
      AND source IS NOT NULL
      AND destination IS NOT NULL
      AND departure_datetime IS NOT NULL
      AND base_fare_bdt IS NOT NULL
      AND tax_surcharge_bdt IS NOT NULL
      AND base_fare_bdt >= 0
      AND tax_surcharge_bdt >= 0
),

deduplicated AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY source, destination, departure_datetime
            ORDER BY loaded_at DESC
        ) AS rn
    FROM validated
)

SELECT
    flight_id,
    airline,
    source,
    destination,
    departure_datetime,
    base_fare_bdt,
    tax_surcharge_bdt,
    total_fare_bdt,
    seasonality,
    season_type,
    route,
    loaded_at,
    validated_at
FROM deduplicated
WHERE rn = 1