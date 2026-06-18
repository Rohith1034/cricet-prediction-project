from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime

from google.cloud import storage
from google.cloud import bigquery

import json
import logging

# ==================================================
# CONFIG
# ==================================================

PROJECT_ID = "cricket-project-497519"

RAW_BUCKET = "cricket-bronze"
BRONZE_BUCKET = "cricket-bronze"

RAW_PREFIX = "reprocess/"
RETRY_PREFIX = "retry-processing/"

DATASET = "cricket_silver_tables"

MATCHES_TABLE = f"{PROJECT_ID}.{DATASET}.matches_ext"
BALL_TABLE = f"{PROJECT_ID}.{DATASET}.ball_by_ball_ext"

# ==================================================
# MAIN FUNCTION
# ==================================================

def identify_unprocessed_matches():

    storage_client = storage.Client()
    bq_client = bigquery.Client()

    raw_bucket = storage_client.bucket(RAW_BUCKET)
    bronze_bucket = storage_client.bucket(BRONZE_BUCKET)

    print("\n" + "=" * 80)
    print("LOADING PROCESSED MATCH IDS FROM BIGQUERY")
    print("=" * 80)

    query = f"""
    SELECT DISTINCT CAST(match_id AS STRING) AS match_id
    FROM `{MATCHES_TABLE}`

    INTERSECT DISTINCT

    SELECT DISTINCT CAST(match_id AS STRING) AS match_id
    FROM `{BALL_TABLE}`
    """

    processed_ids = {
        row.match_id
        for row in bq_client.query(query).result()
        if row.match_id
    }

    print(f"Processed matches found in BOTH tables : {len(processed_ids)}")

    print("\n" + "=" * 80)
    print("SCANNING RAW JSON FILES")
    print("=" * 80)

    blobs = list(storage_client.list_blobs(
        RAW_BUCKET,
        prefix=RAW_PREFIX
    ))

    total_files = 0
    moved_files = 0
    valid_files = 0
    error_files = 0

    for blob in blobs:

        if not blob.name.endswith(".json"):
            continue

        total_files += 1

        try:

            print(f"\nProcessing: {blob.name}")

            data = json.loads(blob.download_as_text())

            # --------------------------------------------------
            # Extract Match ID
            # --------------------------------------------------

            match_id = None

            info = data.get("info", {})

            # Cricsheet format
            match_id = info.get("match_type_number")

            # fallback
            if match_id is None:
                match_id = (
                    info.get("event", {})
                    .get("match_number")
                )

            if match_id is None:
                print(
                    f"❌ Match ID not found in JSON. Moving to retry."
                )

                move_to_retry(
                    storage_client,
                    RAW_BUCKET,
                    BRONZE_BUCKET,
                    blob.name
                )

                moved_files += 1
                continue

            match_id = str(match_id)

            print(f"Match ID = {match_id}")

            # --------------------------------------------------
            # Check existence
            # --------------------------------------------------

            if match_id in processed_ids:

                print(
                    f"✅ Match {match_id} already processed."
                )

                valid_files += 1

            else:

                print(
                    f"❌ Match {match_id} missing in BigQuery."
                )

                print(
                    f"Moving {blob.name} -> retry-processing/"
                )

                move_to_retry(
                    storage_client,
                    RAW_BUCKET,
                    BRONZE_BUCKET,
                    blob.name
                )

                moved_files += 1

        except Exception as e:

            error_files += 1

            print(
                f"ERROR processing {blob.name}: {str(e)}"
            )

    print("\n" + "=" * 80)
    print("SUMMARY")
    print("=" * 80)

    print(f"Total JSON Files     : {total_files}")
    print(f"Already Processed    : {valid_files}")
    print(f"Moved To Retry       : {moved_files}")
    print(f"Errors               : {error_files}")

    print("=" * 80)


# ==================================================
# MOVE FILE
# ==================================================

def move_to_retry(
    storage_client,
    source_bucket_name,
    destination_bucket_name,
    source_blob_name
):

    source_bucket = storage_client.bucket(source_bucket_name)
    destination_bucket = storage_client.bucket(destination_bucket_name)

    source_blob = source_bucket.blob(source_blob_name)

    filename = source_blob_name.split("/")[-1]

    destination_blob_name = (
        f"{RETRY_PREFIX}{filename}"
    )

    destination_bucket.copy_blob(
        source_blob,
        destination_bucket,
        destination_blob_name
    )

    source_blob.delete()

    print(
        f"Moved: gs://{source_bucket_name}/{source_blob_name}"
    )

    print(
        f"   -> gs://{destination_bucket_name}/{destination_blob_name}"
    )


# ==================================================
# DAG
# ==================================================

default_args = {
    "owner": "airflow"
}

with DAG(
    dag_id="identify_unprocessed_matches",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["cricket", "validation"]
) as dag:

    validate_task = PythonOperator(
        task_id="identify_unprocessed_matches",
        python_callable=identify_unprocessed_matches
    )