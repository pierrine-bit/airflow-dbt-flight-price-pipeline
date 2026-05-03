
# Flight Price Analysis Pipeline

## Overview

This project builds an end-to-end ELT (Extract, Load, Transform) pipeline for analyzing flight price data in Bangladesh.

The pipeline uses:

- Apache Airflow for workflow orchestration
- MySQL for staging
- PostgreSQL for analytics
- dbt for transformation and testing
- Docker for environment management


## Architecture

```text
CSV File
   ↓
Airflow
   ↓
MySQL (Staging)
   ↓
PostgreSQL (Raw)
   ↓
dbt (Transform + Test)
   ↓
Analytics Tables
   ↓
Quality Validation
````

## Pipeline Features

* Automated daily pipeline execution
* Chunk-based batch loading
* Row count validation between pipeline stages
* Retry handling and execution timeout
* Logging and task monitoring
* dbt model testing
* Idempotent pipeline execution


## Analytics Outputs

The pipeline produces the following analytical tables:

* Average Fare by Airline
* Booking Count by Airline
* Popular Routes
* Peak vs Non-Peak Fare Comparison
* Seasonal Fare Trends. These outputs support pricing analysis, demand analysis, and route performance monitoring.


## Project Structure

```text
flight_price_analysis/
│
├── dags/
│   ├── flight_price_analysis_dag.py
│   └── flight_analysis/
│       ├── macros/
│       │   └── validation_macros.sql
│       │
│       ├── models/
│       │   ├── staging/
│       │   │   ├── schema.yml
│       │   │   ├── sources.yml
│       │   │   └── stg_flight_prices_raw.sql
│       │   │
│       │   └── mart/
│       │       ├── fct_flight_prices_clean.sql
│       │       ├── avg_fare_by_airline.sql
│       │       ├── booking_count_by_airline.sql
│       │       ├── popular_routes.sql
│       │       ├── peak_vs_non_peak_fares.sql
│       │       └── seasonal_fares.sql
│       │
│       ├── tests/
│       │   ├── test_fct_flight_prices_clean_fares.sql
│       │   └── test_fct_flight_prices_clean_not_null.sql
│       │
│       ├── dbt_project.yml
│       └── profiles.yml
│
├── data/
│   └── Flight_Price_Dataset_of_Bangladesh.csv
│
├── docs/
│   ├── project_report.md
│   ├── system_architecture.md
│   └── test_cases.md
│
├── Dockerfile
├── docker-compose.yaml
├── requirements.txt
├── README.md
└── .gitignore
```


## Execution

### Start services

```bash
docker compose up -d
```

### Trigger the pipeline

```bash
docker exec -it flight_price_analysis-airflow-apiserver-1 airflow dags trigger flight_price_analysis
```

### Monitor execution

Airflow UI:

```text
http://localhost:8080
```


## Validation

Connect to PostgreSQL:

```bash
docker exec -it postgres_analytics psql -U postgres -d flight_analytics
```

Run validation queries:

```sql
SELECT COUNT(*) FROM fct_flight_prices_clean;
SELECT COUNT(*) FROM avg_fare_by_airline;
SELECT COUNT(*) FROM booking_count_by_airline;
SELECT COUNT(*) FROM popular_routes;
SELECT COUNT(*) FROM peak_vs_non_peak_fares;
SELECT COUNT(*) FROM seasonal_fares;
```

Validation checks include:

* Non-null validation
* Duplicate detection
* Negative fare validation
* Row count consistency
* dbt model tests

## Results

After pipeline execution:

* Airflow DAG completes successfully
* dbt models are created
* dbt tests pass
* KPI tables are populated

Reference output:

| Table                    | Example Row Count |
| ------------------------ | ----------------- |
| fct_flight_prices_clean  | ~56,000+          |
| avg_fare_by_airline      | ~20+              |
| booking_count_by_airline | ~20+              |
| popular_routes           | ~100+             |
| peak_vs_non_peak_fares   | Summary           |
| seasonal_fares           | Summary           |

In this execution, the clean fact table contained approximately **56,982 rows**.


## Design Principles

This pipeline follows:

* Separation of orchestration and transformation
* Layered data architecture
* Reusable transformation logic
* Automated data quality validation
* Reproducible containerized deployment

## Final Status

* Pipeline runs end-to-end successfully
* All transformations complete without errors
* All data quality checks pass
* KPI outputs are validated

