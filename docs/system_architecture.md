
# System Architecture

## Overview

The pipeline follows an ELT (Extract, Load, Transform) architecture to process and analyze flight price data.

Airflow orchestrates data movement, while dbt handles transformation and validation.


## Data Flow

CSV File  
→ Airflow DAG  
→ MySQL (Staging Layer)  
→ PostgreSQL (Raw Layer)  
→ dbt (Transformation Layer)  
→ PostgreSQL (Analytics Tables)  
→ Final Quality Check  


## Components

### Data Source

- CSV file containing raw flight price data


### Orchestration (Airflow)

- Executes and manages the pipeline
- Handles task dependencies and scheduling
- Controls ingestion, data transfer, dbt execution, and final validation


### Staging Layer (MySQL)

- Stores raw ingested data
- Serves as an intermediate loading layer


### Raw Layer (PostgreSQL)

- Receives data from MySQL
- Preserves original structure for dbt transformation


### Transformation (dbt)

- Cleans and standardizes data
- Applies business logic
- Builds fact and KPI tables
- Executes data quality tests


### Analytics Layer

Final tables stored in PostgreSQL:

- fct_flight_prices_clean  
- avg_fare_by_airline  
- booking_count_by_airline  
- popular_routes  
- peak_vs_non_peak_fares  
- seasonal_fares  


### Data Validation

- dbt tests ensure data quality
- Final quality check confirms completeness and consistency


## Design Principles

- Separation of concerns between orchestration and transformation  
- Idempotent pipeline execution  
- Modular and scalable design  
- Integrated data validation  


## Summary

The architecture provides a clear and maintainable pipeline by separating orchestration and transformation, ensuring reliable data processing and high data quality.

