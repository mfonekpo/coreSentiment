import pandas as pd
from airflow.sdk import task
from pathlib import Path
from airflow.providers.postgres.hooks.postgres import PostgresHook
from sqlalchemy import create_engine
import pendulum
from pendulum import duration

transformed_dir = Path("/opt/airflow/transformed_data")
data_dir = Path("/opt/airflow/data")

@task(
    retries=3,
    retry_delay=pendulum.duration(minutes=3)
)
def load_transformed_data(filename = f"{transformed_dir}/pageviews.parquet"):
    
    # 1. FIX: Check the file path itself
    file_path = Path(filename)
    if not file_path.is_file():
        # Raise an exception if file is truly missing
        raise FileNotFoundError(f"Transformed data file not found: {file_path}")

    print(f"File {file_path} exists, loading...")
    data = pd.read_parquet(file_path)

    # 2. Add: Check if the DataFrame is empty
    if data.empty:
        print("WARNING: Data read successfully but DataFrame is empty. Skipping load.")
        # Return success, but warn the user.
        return 

    POSTGRES_CONN_ID = "pageviews_database"
    hook = PostgresHook(POSTGRES_CONN_ID)
    engine = hook.get_sqlalchemy_engine()
    
    try:
        data.to_sql(
            "pageviews",
            con=engine,
            if_exists="replace", # Use 'replace' for idempotency
            index=False,
            schema="analytics"
        )
        print(f"SUCCESS: {len(data)} rows loaded to analytics.pageviews.")
    except Exception as e:
        print(f"Error loading data to Database: {e}")
        raise # Re-raise the exception to fail the Airflow task



@task(
    retries=3,
    retry_delay=pendulum.duration(minutes=3)
)
def load_staging_data(filename = f"{data_dir}/pageviews.parquet"):
    
    # 1. FIX: Check the file path itself
    file_path = Path(filename)
    if not file_path.is_file():
        # Raise an exception if file is truly missing
        raise FileNotFoundError(f"data file not found: {file_path}")

    print(f"File {file_path} exists, loading...")
    data = pd.read_parquet(file_path)

    # 2. Add: Check if the DataFrame is empty
    if data.empty:
        print("WARNING: Data read successfully but DataFrame is empty. Skipping load.")
        # Return success, but warn the user.
        return 

    POSTGRES_CONN_ID = "pageviews_database"
    hook = PostgresHook(POSTGRES_CONN_ID)
    engine = hook.get_sqlalchemy_engine()
    
    try:
        data.to_sql(
            "pageviews",
            con=engine,
            if_exists="replace", # Use 'replace' for idempotency
            index=False,
            schema="analytics"
        )
        print(f"SUCCESS: {len(data)} rows loaded to staging.pageviews.")
    except Exception as e:
        print(f"Error loading data to Database: {e}")
        raise # Re-raise the exception to fail the Airflow task