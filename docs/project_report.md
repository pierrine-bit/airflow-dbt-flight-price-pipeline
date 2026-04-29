
# Flight Price Analysis Project Report

## 1. Introduction

This project builds a data pipeline to analyze flight price data in Bangladesh using an ELT approach.  
It integrates Airflow for orchestration and dbt for transformation and validation.


## 2. Pipeline Architecture

The pipeline follows this flow:

CSV → Airflow → MySQL → PostgreSQL → dbt → Analytics Tables

Airflow manages data movement and execution, while dbt handles transformation and data quality.


## 3. Workflow Overview

A single Airflow DAG (`flight_price_analysis`) orchestrates the pipeline:

- Data ingestion into MySQL
- Data transfer to PostgreSQL
- Execution of dbt models
- Final data validation. 
This ensures a consistent and automated workflow.


## 4. Data Transformation

Transformation is performed using dbt models:

- Data cleaning and standardization  
- Type conversion and filtering  
- Calculation of total fare  
- Generation of fact and KPI tables. All transformation logic is centralized in dbt, improving maintainability and reuse.

## 5. KPIs

The pipeline produces the following analytics outputs:

- Average Fare by Airline  
- Booking Count by Airline  
- Popular Routes  
- Peak vs Non-Peak Fare Comparison  
- Seasonal Fare Trends  

## 6. Data Validation

Data quality is enforced through:

### dbt Tests
- Not null checks  
- Uniqueness checks  
- Business rule validation  

### Final Validation
- Ensures tables are populated  
- Confirms valid data ranges  
- Detects inconsistencies  


## 7. Key Improvements

The final design addresses common pipeline issues:

- Single DAG instead of fragmented workflows  
- Use of batching for efficient loading  
- Centralized transformation using dbt  
- Removal of hardcoded values through configuration  
- Integration of data validation into the pipeline  


## 8. Conclusion

The pipeline demonstrates a scalable and maintainable ELT design.  
By separating orchestration and transformation, it ensures reliable data processing and high data quality.
