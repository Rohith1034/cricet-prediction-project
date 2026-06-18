from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import numpy as np
import os

from google.cloud import storage

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *


spark = SparkSession.builder.appName("raw_data_to_silver").getOrCreate()

def spark_details():
    print(spark)

def move_raw_data_to_bronze():
    cloud = storage.Client()
    bucket_name = "cricket-bronze"
    bucket = cloud.bucket(bucket_name)
    print(bucket)
    for file_name in os.listdir("../raw_data"):

        local_file_path = os.path.join(LOCAL_FOLDER, file_name)

        if os.path.isfile(local_file_path):
            blob = bucket.blob(f"raw/{file_name}")

            blob.upload_from_filename(local_file_path)

            print(f"Uploaded {file_name}")


with DAG (
        dag_id="raw_to_bronze",

        start_date=datetime(2025, 1, 1),

        schedule="@daily",

        catchup=False,

        tags=["spark", "bronze", "silver"]
) as dag:
    task1 = PythonOperator(
        task_id = "dummy_task",
        python_callable=spark_details
    )

    task2 = PythonOperator(
        task_id ="move_data_to_bronze",
        python_callable=move_raw_data_to_bronze
    )

    task1 >> task2