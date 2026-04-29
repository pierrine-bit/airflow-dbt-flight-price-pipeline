
# Test Cases

## 1. DAG Execution

**Description:**  
Verify that the Airflow DAG runs successfully.

**Steps:**
1. Open Airflow UI.
2. Trigger the DAG `flight_price_analysis`.
3. Monitor task execution.

**Expected Outcome:**  
All DAG tasks complete successfully.

**Actual Outcome:**  
Passed.


## 2. CSV Ingestion to MySQL

**Description:**  
Verify that raw CSV data is loaded into MySQL staging.

**Steps:**
```sql
SELECT COUNT(*) FROM flight_prices_raw;
````

**Expected Outcome:**
The row count is greater than zero and matches the ingested CSV records.

**Actual Outcome:**
Passed.


## 3. MySQL to PostgreSQL Transfer

**Description:**
Verify that raw data is copied from MySQL to PostgreSQL.

**Steps:**

```sql
SELECT COUNT(*) FROM flight_prices_raw;
```

**Expected Outcome:**
PostgreSQL raw table contains the transferred records.

**Actual Outcome:**
Passed.


## 4. dbt Model Execution

**Description:**
Verify that dbt models run successfully.

**Steps:**

```bash
dbt run --profiles-dir .
```

**Expected Outcome:**
All dbt models are created successfully.

**Actual Outcome:**
Passed. `PASS=7`


## 5. dbt Data Tests

**Description:**
Verify data quality using dbt tests.

**Steps:**

```bash
dbt test --profiles-dir .
```

**Expected Outcome:**
All dbt tests pass without errors.

**Actual Outcome:**
Passed. `PASS=15 WARN=0 ERROR=0`


## 6. Fact Table Validation

**Description:**
Verify that the clean fact table contains valid data.

**Steps:**

```sql
SELECT COUNT(*) FROM fct_flight_prices_clean;
```

**Expected Outcome:**
The table contains cleaned flight price records.

**Actual Outcome:**
Passed. `56,982 rows`


## 7. KPI Table Validation

**Description:**
Verify that all KPI tables are populated.

**Steps:**

```sql
SELECT COUNT(*) FROM avg_fare_by_airline;
SELECT COUNT(*) FROM booking_count_by_airline;
SELECT COUNT(*) FROM popular_routes;
SELECT COUNT(*) FROM peak_vs_non_peak_fares;
SELECT COUNT(*) FROM seasonal_fares;
```

**Expected Outcome:**
All KPI tables contain results.

**Actual Outcome:**
Passed.


## 8. Final Quality Check

**Description:**
Verify that the final Airflow validation step confirms pipeline quality.

**Steps:**

1. Trigger the DAG.
2. Check the `final_quality_check` task.

**Expected Outcome:**
The final quality check completes successfully with no validation errors.

**Actual Outcome:**
Passed.
