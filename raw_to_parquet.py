from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
from google.cloud import storage
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.window import Window
from pyspark.sql.types import *
import os
import shutil

# =========================
# CONFIG
# =========================

RAW_BUCKET = "cricket-bronze"
RAW_PREFIX = "json/"
PROCESSED_PREFIX = "processed/"

SILVER_BUCKET = "cricket-silver"

LOCAL_RAW_PATH = "/tmp/raw_data"
LOCAL_SILVER_PATH = "/tmp/cricket_silver"

os.makedirs(LOCAL_RAW_PATH, exist_ok=True)
os.makedirs(LOCAL_SILVER_PATH, exist_ok=True)

# =========================
# SPARK SESSION
# =========================


MAX_FILES_PER_RUN = 100
def create_spark_session():

    spark = (
        SparkSession.builder
        .appName("international_cricket_pipeline")
        .config("spark.driver.memory", "8g")
        .config("spark.executor.memory", "8g")
        .config("spark.sql.shuffle.partitions", "64")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    return spark

# =========================
# DOWNLOAD ONLY NEW FILES
# =========================


def download_new_files():

    client = storage.Client()
    bucket = client.bucket(RAW_BUCKET)

    blobs = bucket.list_blobs()

    downloaded_files = []

    for blob in blobs:

        if len(downloaded_files) >= MAX_FILES_PER_RUN:
            break

        if not blob.name.endswith(".json"):
            continue

        filename = blob.name.split("/")[-1]

        local_path = os.path.join(
            LOCAL_RAW_PATH,
            filename
        )

        # Skip already existing files
        if os.path.exists(local_path):
            continue

        blob.download_to_filename(local_path)

        downloaded_files.append(filename)

        print(f"Downloaded: {filename}")

    print(f"Downloaded {len(downloaded_files)} files")

    return downloaded_files





# =========================
# TRANSFORM DATA
# =========================

def data_transformation(ti):
    spark = create_spark_session()

    files = ti.xcom_pull( task_ids="download_new_files" )
    if not files:
        print("No new files found")
        return

    print(f"Files received from XCom: {len(files)}")

    for file in files:

        print(f"Processing: {file}")

        file_path = os.path.join(LOCAL_RAW_PATH, file)

        if not os.path.exists(file_path):
            print(f"Missing file: {file}")
            continue

        df = (
            spark.read
            .option("multiline", True)
            .json(file_path)
        )

        team1 = df.select(col("info.teams")[0]).collect()[0][0]
        team2 = df.select(col("info.teams")[1]).collect()[0][0]

        # =========================
        # MATCHES TABLE
        # =========================

        match_df = df.select(

            get_json_object(
                to_json(col("info")),
                "$.match_type_number"
            ).alias("match_id"),

            get_json_object(
                to_json(col("info")),
                "$.dates[0]"
            ).alias("date"),

            get_json_object(
                to_json(col("info")),
                "$.season"
            ).alias("season"),

            coalesce(get_json_object(to_json(col("info")), "$.city"), lit(None)).alias("city"),

            coalesce(get_json_object(to_json(col("info")), "$.venue"), lit(None)).alias("venue"),

            lit(team1).alias("team1"),

            lit(team2).alias("team2"),

            coalesce(get_json_object(to_json(col("info")), "$.toss.winner"), lit(None)).alias("toss_winner"),

            coalesce(get_json_object(to_json(col("info")), "$.toss.decision"), lit(None)).alias("toss_decision"),

            coalesce(get_json_object(to_json(col("info")), f"$.players.{team1}"), lit(None)).alias("team1_players"),

            coalesce(get_json_object(to_json(col("info")), f"$.players.{team2}"), lit(None)).alias("team2_players"),

            coalesce(get_json_object(to_json(col("info")), "$.outcome.winner"), lit(None)).alias("winner_team"),

            coalesce(get_json_object(to_json(col("info")), "$.outcome.by.runs"), lit(None)).alias("won_by_runs"),

            coalesce(get_json_object(to_json(col("info")), "$.outcome.by.wickets"), lit(None)).alias("won_by_wickets")

        )

        match_df.write \
            .mode("append") \
            .partitionBy("season") \
            .parquet(f"{LOCAL_SILVER_PATH}/matches")

        # =========================
        # Player
        # =========================

        players_json_df = df.select(
            from_json(to_json(col("info.registry.people")), MapType(StringType(), StringType())).alias(
                "people_registry"),
            from_json(to_json(col("info.players")), MapType(StringType(), ArrayType(StringType()))).alias(
                "players_map")
        )

        # 2. Explode teams map
        exploded_teams_df = players_json_df.select(
            col("people_registry"),
            explode(col("players_map")).alias("team_name", "player_list")
        )

        # 3. Explode player arrays
        loaded_df = exploded_teams_df.select(
            col("team_name").alias("team"),
            explode(col("player_list")).alias("player_name"),
            col("people_registry")
        )

        # 4. Extract IDs dynamically for this match's players
        current_match_players = loaded_df.select(
            col("people_registry").getItem(col("player_name")).alias("player_id"),
            col("player_name"), col("team"),
            lit(None).cast("string").alias("primary_player_role")
        )

        current_match_players.write \
            .mode("append") \
            .parquet(f"{LOCAL_SILVER_PATH}/players")

        # =========================
        # BALL BY BALL
        # =========================

        inngings_df = df.select(
            coalesce(
                get_json_object(to_json(col("info")), "$.match_type_number"),
                lit(None)
            ).alias("match_id"),

            coalesce(
                get_json_object(to_json(col("info")), "$.season"),
                lit(None)
            ).alias("season"),

            coalesce(
                get_json_object(to_json(col("info")), "$.dates[0]"),
                lit(None)
            ).alias("date"),

            coalesce(
                get_json_object(to_json(col("info")), "$.city"),
                lit(None)
            ).alias("city"),

            coalesce(
                get_json_object(to_json(col("info")), "$.venue"),
                lit(None)
            ).alias("venue"),

            when(
                get_json_object(to_json(col("innings")), "$.target").isNull(), 1) \
                .otherwise(2) \
                .alias("innings"),

            explode(
                col("innings"))
                .alias("inning")
        )

        # inngings_df.show(1)

        overs_df = inngings_df.select(
            col("match_id"),
            col("season"),
            col("date"),
            col("city"),
            col("venue"),
            col("innings"),
            explode(
                col("inning.overs")
            ).alias("overs")
        )

        deliveries_df = overs_df.select(
            col("match_id"),
            col("season"),
            col("date"),
            col("city"),
            col("venue"),
            col("innings"),
            coalesce(
                get_json_object(to_json(col("overs")), "$.over"),
                lit(0)
            ).alias("over"),
            explode(col("overs.deliveries")).alias("ball")
        )

        # deliveries_df.show(10)

        final_df = deliveries_df.select(
            col("match_id"),

            col("season"),

            col("date"),

            col("city"),

            col("venue"),

            col("innings"),

            when(col("innings") == 1, lit(team1))
            .otherwise(lit(team2))
            .alias("batting_team"),

            when(col("innings") == 1, lit(team2))
            .otherwise(lit(team1))
            .alias("bowling_team"),

            col("over"),

            monotonically_increasing_id().alias("ball_id"),

            coalesce(
                get_json_object(to_json(col("ball")), "$.batter"),
                lit(None)
            ).alias("striker"),

            coalesce(
                get_json_object(to_json(col("ball")), "$.non_striker"),
                lit(None)
            ).alias("non_striker"),

            coalesce(
                get_json_object(to_json(col("ball")), "$.bowler"),
                lit(None)
            ).alias("bowler"),

            coalesce(
                get_json_object(to_json(col("ball.runs")), "$.batter"),
                lit(None)
            ).alias("batter_runs"),

            coalesce(
                get_json_object(to_json(col("ball.runs")), "$.extras"),
                lit(None)
            ).alias("extras_runs"),

            coalesce(
                get_json_object(to_json(col("ball.runs")), "$.total"),
                lit(None)
            ).alias("total_runs"),

            get_json_object(
                to_json(col("ball")),
                "$.wickets[0].kind"
            ).alias("wicket_kind"),

            get_json_object(
                to_json(col("ball")),
                "$.wickets[0].player_out"
            ).alias("player_out"),

            when(
                col("innings") == 2,
                sum(
                    coalesce(
                        get_json_object(to_json(col("ball.runs")), "$.total"),
                        lit(0)
                    ).cast("int")
                ).over(Window.partitionBy("match_id")) + 1
            ).otherwise(lit(None)).alias("target")
        )

        final_df.write \
            .mode("append") \
            .partitionBy("season") \
            .parquet(f"{LOCAL_SILVER_PATH}/ball_by_ball")

        print(f"Completed: {file}")

# =========================
# UPLOAD PARQUET TO GCS
# =========================

def upload_silver_to_gcs():

    client = storage.Client()
    bucket = client.bucket(SILVER_BUCKET)

    for root, dirs, files in os.walk(LOCAL_SILVER_PATH):

        for file in files:

            if file.startswith(".") or file.endswith(".crc"):
                continue

            local_file = os.path.join(root, file)

            relative_path = os.path.relpath(
                local_file,
                LOCAL_SILVER_PATH
            )

            blob = bucket.blob(relative_path)

            blob.upload_from_filename(local_file)

            print(f"Uploaded: {relative_path}")

# =========================
# ARCHIVE PROCESSED FILES
# =========================

def archive_processed_files(ti):

    client = storage.Client()
    bucket = client.bucket(RAW_BUCKET)

    for file in os.listdir(LOCAL_RAW_PATH):

        if not file.endswith(".json"):
            continue

        source_blob_name = f"{file}"
        destination_blob_name = f"{PROCESSED_PREFIX}{file}"

        source_blob = bucket.blob(source_blob_name)

        bucket.copy_blob(
            source_blob,
            bucket,
            destination_blob_name
        )

        source_blob.delete()

        print(f"Archived: {file}")

        # Remove local file
        os.remove(
            os.path.join(LOCAL_RAW_PATH, file)
        )

    if os.path.exists(LOCAL_SILVER_PATH):
        shutil.rmtree(LOCAL_SILVER_PATH)
        os.makedirs(LOCAL_SILVER_PATH, exist_ok=True)
        print("Cleared local silver directory for the next run.")

# =========================
# DAG
# =========================

with DAG(

    dag_id="raw_to_silver_incremental",

    start_date=datetime(2025, 1, 1),

    schedule="*/20 * * * *",

    catchup=False,

    max_active_runs = 1,

    tags=["cricket", "spark", "incremental"]

) as dag:

    download_task = PythonOperator(
        task_id="download_new_files",
        python_callable=download_new_files
    )

    transform_task = PythonOperator(
        task_id="transform_data",
        python_callable=data_transformation
    )

    upload_task = PythonOperator(
        task_id="upload_silver",
        python_callable=upload_silver_to_gcs
    )

    archive_task = PythonOperator(
        task_id="archive_processed_files",
        python_callable=archive_processed_files
    )

    download_task >> transform_task >> upload_task >> archive_task
