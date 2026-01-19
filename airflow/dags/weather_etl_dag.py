from airflow import DAG
from airflow.decorators import task
from datetime import datetime, timedelta
import sys

sys.path.append("/opt/airflow/project")
from etl.pipeline import extract, transform, load, CITIES

default_args = {"owner": "airflow", "retries": 2, "retry_delay": timedelta(minutes=2)}

@task(task_id="extract_weather")
def extract_task():
    """Extract weather data for all cities"""
    extracted_data = {}
    for city in CITIES:
        print(f"Extracting weather data for {city['city']}...")
        df = extract(city["lat"], city["lon"])
        extracted_data[city["city"]] = df
    print("✓ Extraction completed")
    return extracted_data

@task(task_id="transform_weather")
def transform_task(extracted_data):
    """Transform extracted data for all cities"""
    transformed_data = {}
    for city in CITIES:
        if city["city"] in extracted_data:
            print(f"Transforming data for {city['city']}...")
            df = extracted_data[city["city"]]
            transformed_df = transform(df, city["city"], city["lat"], city["lon"])
            transformed_data[city["city"]] = transformed_df
    print("✓ Transformation completed")
    return transformed_data

@task(task_id="load_weather")
def load_task(transformed_data):
    """Load transformed data to PostgreSQL"""
    for city in CITIES:
        if city["city"] in transformed_data:
            print(f"Loading data for {city['city']} to PostgreSQL...")
            df = transformed_data[city["city"]]
            load(df)
    print("✓ Loading completed - ETL pipeline finished successfully!")

with DAG(
    dag_id="weather_etl_pipeline",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule_interval="@daily",
    catchup=False,
) as dag:
    extracted = extract_task()
    transformed = transform_task(extracted)
    load_task(transformed)
