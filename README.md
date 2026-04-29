
# Flight Price Analysis Pipeline (Airflow + dbt)

## Overview

This project builds an end-to-end ELT (Extract, Load, Transform) data pipeline to analyze flight price data in Bangladesh.

It is designed using modern data engineering tools:

- Apache Airflow for orchestration
- MySQL for staging
- PostgreSQL for analytics
- dbt for transformation and validation
- Docker for environment management


## Architecture

The pipeline follows an ELT workflow:

CSV File  
→ Airflow DAG  
→ MySQL (Staging Layer)  
→ PostgreSQL (Raw Layer)  
→ dbt (Transformation & Validation)  
→ PostgreSQL (Analytics Tables)  
→ Final Quality Check  


## Key Features

- Automated ingestion of CSV data  
- Transformation and cleaning using dbt  
- KPI computation through dbt models  
- Data validation with dbt tests  
- Idempotent and reproducible pipeline  
- Clear separation between orchestration and transformation  


## KPIs

The pipeline produces the following analytics outputs:

- Average Fare by Airline  
- Booking Count by Airline  
- Popular Routes  
- Peak vs Non-Peak Fare Comparison  
- Seasonal Fare Trends  


## Project Structure

```

flight_price_analysis/
│
├── dags/
│   └── flight_price_analysis_dag.py
│
├── data/
│   └── Flight_Price_Dataset_of_Bangladesh.csv
│
├── flight_analysis/
│   ├── models/
│   │   ├── staging/
│   │   └── marts/
│   ├── tests/
│   ├── dbt_project.yml
│   └── profiles.yml
│
├── docs/
│   ├── project_report.md
│   ├── system_architecture.md
│   └── test_cases.md
│
├── docker-compose.yaml
├── requirements.txt
├── README.md
└── .gitignore

```

---

## How to Run

### 1. Start services

```bash
docker compose up -d
```

### 2. Trigger the pipeline

```bash
docker exec -it flight_price_analysis-airflow-apiserver-1 airflow dags trigger flight_price_analysis
```

### 3. Monitor execution

Open Airflow UI:

[http://localhost:8080](http://localhost:8080)

### 4. Verify results

```bash
docker exec -it postgres_analytics psql -U postgres -d flight_analytics
```

```sql
SELECT COUNT(*) FROM fct_flight_prices_clean;
SELECT COUNT(*) FROM avg_fare_by_airline;
SELECT COUNT(*) FROM booking_count_by_airline;
SELECT COUNT(*) FROM popular_routes;
SELECT COUNT(*) FROM peak_vs_non_peak_fares;
SELECT COUNT(*) FROM seasonal_fares;
```


## Expected Results

After execution:

* The DAG completes successfully
* dbt models are created
* dbt tests pass
* KPI tables are populated

### Reference Output

| Table                    | Example Row Count |
| ------------------------ | ----------------- |
| fct_flight_prices_clean  | ~56,000+          |
| avg_fare_by_airline      | ~20+              |
| booking_count_by_airline | ~20+              |
| popular_routes           | ~100+             |
| peak_vs_non_peak_fares   | Small summary     |
| seasonal_fares           | Small summary     |

> Note: In this run, the cleaned dataset contained approximately 56,982 rows.


## Data Validation

Data quality is enforced using dbt tests:

* Non-null checks on critical fields
* Uniqueness constraints
* Valid fare values (no negatives)
* Fact table consistency. and All dbt tests passed successfully.


## Design Approach

The pipeline separates responsibilities:

* Airflow → orchestration and scheduling
* dbt → transformation and validation
This  approach improves scalability, maintainability, and data reliability.


## Final Status

* Pipeline runs end-to-end successfully
* All transformations and tests complete without errors
* KPI outputs are accurate and validated
