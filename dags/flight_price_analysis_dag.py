"""
Flight Price Analysis ELT Pipeline

Orchestrates an end-to-end pipeline:
- Load CSV data into MySQL staging
- Transfer raw data to PostgreSQL
- Run dbt transformations and KPI models
- Validate final outputs
"""

from airflow import DAG
from airflow.decorators import task
from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.models import Variable
from pathlib import Path
from cosmos import DbtTaskGroup, ProjectConfig, ProfileConfig

from datetime import datetime, timedelta
import pandas as pd
import logging
import os
from sqlalchemy import text

DEFAULT_DBT_ROOT_PATH = Path(__file__).parent / "flight_analysis"
DBT_ROOT_PATH = Path(os.getenv("DBT_ROOT_PATH", DEFAULT_DBT_ROOT_PATH))

DEFAULT_DATA_PATH = "/opt/airflow/data/Flight_Price_Dataset_of_Bangladesh.csv"

MYSQL_CONN_ID = "mysql_staging"
POSTGRES_CONN_ID = "postgres_analytics"

CHUNK_SIZE = 5000

default_args = {
    "owner": "data_engineer",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=30),
    "email_on_failure": False,
    "email_on_retry": False,
}


with DAG(
    dag_id="flight_price_analysis",
    description="End-to-end Airflow ELT pipeline for Bangladesh flight price analysis using dbt transformations",
    default_args=default_args,
    start_date=datetime(2026, 4, 20),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["flight", "elt", "mysql", "postgres", "dbt"],
) as dag:

    @task(do_xcom_push=True, multiple_outputs=True)
    def ingest_csv_to_mysql():
        """Load CSV data into MySQL staging and return row count."""
        data_path = Variable.get("flight_data_path", default_var=DEFAULT_DATA_PATH)

        if not os.path.exists(data_path):
            raise FileNotFoundError(f"CSV file not found: {data_path}")

        df = pd.read_csv(data_path)

        if df.empty:
            raise ValueError("CSV file is empty")

        df = df.rename(columns={
            "Airline": "airline",
            "Source": "source",
            "Source Name": "source_name",
            "Destination": "destination",
            "Destination Name": "destination_name",
            "Departure Date & Time": "departure_datetime",
            "Arrival Date & Time": "arrival_datetime",
            "Duration (hrs)": "duration_hrs",
            "Stopovers": "stopovers",
            "Aircraft Type": "aircraft_type",
            "Class": "class",
            "Booking Source": "booking_source",
            "Base Fare (BDT)": "base_fare_bdt",
            "Tax & Surcharge (BDT)": "tax_surcharge_bdt",
            "Total Fare (BDT)": "total_fare_bdt",
            "Seasonality": "seasonality",
            "Days Before Departure": "days_before_departure",
        })

        df.columns = df.columns.str.strip().str.lower()

        mysql_hook = MySqlHook(mysql_conn_id=MYSQL_CONN_ID)
        engine = mysql_hook.get_sqlalchemy_engine()

        with engine.begin() as conn:
            conn.execute(text("CREATE DATABASE IF NOT EXISTS flight_staging"))
            conn.execute(text("DROP TABLE IF EXISTS flight_staging.flight_prices_raw"))

        df.to_sql(
            name="flight_prices_raw",
            con=engine,
            schema="flight_staging",
            if_exists="append",
            index=False,
            chunksize=CHUNK_SIZE,
        )

        raw_count = len(df)
        logging.info("Raw rows loaded into MySQL: %s", raw_count)

        return {"raw_count": raw_count}

    @task
    def create_postgres_raw_table():
        """Create PostgreSQL raw table."""
        pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        engine = pg_hook.get_sqlalchemy_engine()

        with engine.begin() as conn:
            conn.execute(text("""
                CREATE TABLE IF NOT EXISTS flight_prices_raw (
                    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                    airline TEXT,
                    source TEXT,
                    source_name TEXT,
                    destination TEXT,
                    destination_name TEXT,
                    departure_datetime TEXT,
                    arrival_datetime TEXT,
                    duration_hrs TEXT,
                    stopovers TEXT,
                    aircraft_type TEXT,
                    class TEXT,
                    booking_source TEXT,
                    base_fare_bdt TEXT,
                    tax_surcharge_bdt TEXT,
                    total_fare_bdt TEXT,
                    seasonality TEXT,
                    days_before_departure TEXT,
                    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """))

        logging.info("PostgreSQL raw table created successfully")

    @task(do_xcom_push=True, multiple_outputs=True)
    def extract_mysql_to_postgres_raw(**context):
        """Transfer data from MySQL staging to PostgreSQL raw layer."""
        mysql_hook = MySqlHook(mysql_conn_id=MYSQL_CONN_ID)
        mysql_engine = mysql_hook.get_sqlalchemy_engine()

        pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        pg_engine = pg_hook.get_sqlalchemy_engine()

        df = pd.read_sql(
            "SELECT * FROM flight_staging.flight_prices_raw",
            mysql_engine
        )

        extracted_count = len(df)
        expected_count = context["ti"].xcom_pull(
            task_ids="ingest_csv_to_mysql",
            key="raw_count"
        )

        if extracted_count != expected_count:
            raise ValueError(
                f"Row count mismatch between CSV/MySQL and extracted data. "
                f"Expected {expected_count}, got {extracted_count}"
            )

        with pg_engine.begin() as conn:
            conn.execute(text("TRUNCATE TABLE flight_prices_raw RESTART IDENTITY;"))

        df.to_sql(
            name="flight_prices_raw",
            con=pg_engine,
            if_exists="append",
            index=False,
            chunksize=CHUNK_SIZE,
        )

        logging.info(
            "Raw data copied from MySQL to PostgreSQL: %s rows",
            extracted_count
        )

        return {
            "raw_count": expected_count,
            "postgres_raw_count": extracted_count,
        }

    dbt_transform = DbtTaskGroup(
        group_id="dbt_transform",
        project_config=ProjectConfig(
            dbt_project_path=DBT_ROOT_PATH,
        ),
        profile_config=ProfileConfig(
            profile_name="flight_analysis",
            target_name="prod_postgres",
            profiles_yml_filepath=DBT_ROOT_PATH / "profiles.yml",
        ),
    )

    @task
    def final_quality_check():
        """
        Validate fact table and KPI outputs after dbt execution.
        """
        pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        engine = pg_hook.get_sqlalchemy_engine()

        with engine.begin() as conn:
            total_rows = conn.execute(text("""
                SELECT COUNT(*)
                FROM fct_flight_prices_clean;
            """)).scalar()

            negative_fares = conn.execute(text("""
                SELECT COUNT(*)
                FROM fct_flight_prices_clean
                WHERE base_fare_bdt < 0
                   OR tax_surcharge_bdt < 0
                   OR total_fare_bdt < 0;
            """)).scalar()

            duplicate_rows = conn.execute(text("""
                SELECT COUNT(*)
                FROM (
                    SELECT source, destination, departure_datetime, COUNT(*)
                    FROM fct_flight_prices_clean
                    GROUP BY source, destination, departure_datetime
                    HAVING COUNT(*) > 1
                ) duplicates;
            """)).scalar()

            kpi_count = conn.execute(text("""
                SELECT
                    (SELECT COUNT(*) FROM avg_fare_by_airline)
                    +
                    (SELECT COUNT(*) FROM booking_count_by_airline)
                    +
                    (SELECT COUNT(*) FROM popular_routes)
                    +
                    (SELECT COUNT(*) FROM peak_vs_non_peak_fares)
                    +
                    (SELECT COUNT(*) FROM seasonal_fares);
            """)).scalar()

        if total_rows == 0:
            raise ValueError("dbt clean fact table is empty")

        if negative_fares > 0:
            raise ValueError(f"Negative fares detected after dbt transformation: {negative_fares}")

        if duplicate_rows > 0:
            raise ValueError(f"Duplicate records detected after dbt transformation: {duplicate_rows}")

        if kpi_count == 0:
            raise ValueError("dbt KPI tables are empty")

        logging.info("Final quality check passed")
        logging.info("Total clean rows: %s", total_rows)
        logging.info("Total KPI rows: %s", kpi_count)

        return {
            "status": "success",
            "total_rows": total_rows,
            "kpi_count": kpi_count,
        }

    raw_meta = ingest_csv_to_mysql()
    raw_table = create_postgres_raw_table()
    postgres_raw_meta = extract_mysql_to_postgres_raw()
    quality_check = final_quality_check()

    raw_meta >> raw_table >> postgres_raw_meta >> dbt_transform >> quality_check