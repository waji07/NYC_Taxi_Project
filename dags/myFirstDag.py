from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import requests, pathlib
import pandas as pd
from sqlalchemy import create_engine
from airflow.models import Variable

year = Variable.get("taxi_year", default_var=2024)
month = Variable.get("taxi_month", default_var=1)
engine = create_engine("postgresql+psycopg2://airflow:airflow@postgres:5432/airflow")

def download_data(year, month, **kwargs):
    url = f"https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{year}-{month:02d}.parquet"
    path = pathlib.Path("/opt/airflow/dags/data/raw") / f"yellow_{year}_{month}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    r = requests.get(url)
    print("Downloading data...")
    with open(path, "wb") as f:
        f.write(r.content)

def transform_data(year, month, **kwargs):
    path = f"/opt/airflow/dags/data/raw/yellow_{year}_{month}.parquet"
    print("Transforming data...")
    df = pd.read_parquet(path)
    df = df.dropna(subset=["passenger_count", "fare_amount"]).head(1000)
    df['pickup_datetime'] = pd.to_datetime(df['tpep_pickup_datetime'])
    df['dropoff_datetime'] = pd.to_datetime(df['tpep_dropoff_datetime'])
    df['trip_duration'] = (df['tpep_dropoff_datetime'] - df['tpep_pickup_datetime']).dt.total_seconds() / 60
    df.to_parquet(path.replace("raw/yellow_","curated/cleaned_"))

def load_to_postgres(year, month, **kwargs):
    engine = create_engine("postgresql+psycopg2://airflow:airflow@postgres:5432/airflow")
    path = f"/opt/airflow/dags/data/curated/cleaned_{year}_{month}.parquet"
    df = pd.read_parquet(path)
    df.to_sql("trips", engine, if_exists="append", index=False, chunksize=5)

with DAG(
    dag_id='nyc_taxi_pipeline',
    start_date=datetime(2024, 1, 1),
    schedule_interval='@monthly',
    catchup=False
) as dag:

    download_task = PythonOperator(
        task_id="download_data",
        python_callable=download_data,
        op_kwargs={"year": int(year), "month": int(month)}
    )

    transform_task = PythonOperator(
        task_id="transform_data",
        python_callable=transform_data,
        op_kwargs={"year": int(year), "month": int(month)}
    )

    load_task = PythonOperator(
        task_id="load_to_postgres",
        python_callable=load_to_postgres,
        op_kwargs={"year": int(year), "month": int(month)}
    )





    # download_task = PythonOperator(
    #     task_id='download_data',
    #     python_callable=download_data
    # )

    # transform_task = PythonOperator(
    #     task_id='transform_data',
    #     python_callable=transform_data
    # )

    # load_task = PythonOperator(
    #     task_id='load_to_postgres',
    #     python_callable=load_to_postgres
    # )

    download_task >> transform_task >> load_task