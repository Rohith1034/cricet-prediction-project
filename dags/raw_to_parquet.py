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
RAW_PREFIX = "processed/"
PROCESSED_PREFIX = "re-processed/"

SILVER_BUCKET = "cricket-silver"

LOCAL_RAW_PATH = "/tmp/raw_data"
LOCAL_SILVER_PATH = "/tmp/cricket_silver"

os.makedirs(LOCAL_RAW_PATH, exist_ok=True)
os.makedirs(LOCAL_SILVER_PATH, exist_ok=True)

# =========================
# SPARK SESSION
# =========================


MAX_FILES_PER_RUN = 35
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

            coalesce(get_json_object(to_json(col("info")), "$.outcome.by.wickets"), lit(None)).alias("won_by_wickets"),

            coalesce(
                get_json_object(
                    to_json(col("info")),
                    "$.player_of_match[0]"
                ),
                lit(None)
            ).alias("player_of_match"),

            coalesce(
                get_json_object(
                    to_json(col("info")),
                    "$.outcome.result"
                ),
                lit(None)
            ).alias("result")

        )

        # print("Match DF")
        # match_df.show(1,truncate=False)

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
        current_match_players = (
            loaded_df
            .select(
                col("people_registry")
                .getItem(col("player_name"))
                .alias("player_id"),

                col("player_name"),

                col("team")
            )
            .dropDuplicates(["player_id"])
        )

        current_match_players \
            .dropDuplicates(["player_id"])

        # print("Player DF")
        # current_match_players.show(3,truncate=False)

        current_match_players.write \
            .mode("append") \
            .parquet(f"{LOCAL_SILVER_PATH}/players")

        # =========================
        # BALL BY BALL
        # =========================

        innings_df = df.select(
            get_json_object(
                to_json(col("info")),
                "$.match_type_number"
            ).alias("match_id"),

            get_json_object(
                to_json(col("info")),
                "$.season"
            ).alias("season"),

            get_json_object(
                to_json(col("info")),
                "$.dates[0]"
            ).alias("date"),

            get_json_object(
                to_json(col("info")),
                "$.city"
            ).alias("city"),

            get_json_object(
                to_json(col("info")),
                "$.venue"
            ).alias("venue"),

            posexplode(col("innings"))
            .alias("innings_index", "inning")
        )

        overs_df = innings_df.select(
            "*",

            (col("innings_index") + 1)
            .alias("innings"),

            col("inning.team")
            .alias("batting_team"),

            explode(
                col("inning.overs")
            ).alias("over_data")
        )

        deliveries_df = overs_df.select(
            "match_id",
            "season",
            "date",
            "city",
            "venue",
            "innings",
            "batting_team",

            col("over_data.over")
            .cast("int")
            .alias("over"),

            explode(
                col("over_data.deliveries")
            ).alias("ball")
        )

        deliveries_df = deliveries_df.withColumn(
            "bowling_team",
            when(
                col("batting_team") == team1,
                lit(team2)
            ).otherwise(
                lit(team1)
            )
        )

        final_df = deliveries_df.select(
            col("match_id"),

            col("season"),

            col("date"),

            col("city"),

            col("venue"),

            col("innings"),

            col("batting_team"),

            col("bowling_team"),

            col("over"),

            monotonically_increasing_id()
            .alias("ball_id"),

            col("ball.batter")
            .alias("striker"),

            col("ball.non_striker")
            .alias("non_striker"),

            col("ball.bowler")
            .alias("bowler"),

            col("ball.runs.batter")
            .cast("int")
            .alias("batter_runs"),

            col("ball.runs.extras")
            .cast("int")
            .alias("extras_runs"),

            col("ball.runs.total")
            .cast("int")
            .alias("total_runs"),

           get_json_object(
            to_json(col("ball")),
            "$.wickets[0].kind"
           ).alias("wicket_kind"),

            get_json_object(
                to_json(col("ball")),
                "$.wickets[0].player_out"
            ).alias("player_out")
        )

        first_innings_total = (
            final_df
            .filter(col("innings") == 1)
            .groupBy("match_id")
            .agg(
                sum("total_runs")
                .alias("first_innings_score")
            )
        )

        final_df = (
            final_df
            .join(
                first_innings_total,
                "match_id",
                "left"
            )
        )

        final_df = final_df.withColumn(
            "target",
            when(
                col("innings") == 2,
                col("first_innings_score") + 1
            )
        )

        # print("Ball to Ball DF")
        # final_df.show(3,truncate=False)

        final_df.write.mode("append") \
            .parquet(f"{LOCAL_SILVER_PATH}/ball_to_ball")

        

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

# =========================
# ARCHIVE PROCESSED FILES
# =========================

def archive_processed_files(ti):
    client = storage.Client()
    bucket = client.bucket(RAW_BUCKET)

    # Pull the exact files processed during this run from XCom
    files = ti.xcom_pull(task_ids="download_new_files")
    if not files:
        print("No files to archive.")
        return

    print(f"Archiving {len(files)} files...")

    for file in files:
        # Construct the correct GCS source path (e.g., 'json/1001349.json')
        source_blob_name = f"{RAW_PREFIX}{file}" if RAW_PREFIX else file
        destination_blob_name = f"{PROCESSED_PREFIX}{file}"

        source_blob = bucket.blob(source_blob_name)

        try:
            # Copy the blob to its 'processed/' home
            bucket.copy_blob(
                source_blob,
                bucket,
                destination_blob_name
            )
            # Delete the original raw file from 'json/'
            source_blob.delete()
            print(f"Archived in GCS: {source_blob_name} -> {destination_blob_name}")

        except Exception as e:
            print(f"Failed to archive {source_blob_name} in GCS: {str(e)}")

        # Safe local file clean-up
        local_file_path = os.path.join(LOCAL_RAW_PATH, file)
        if os.path.exists(local_file_path):
            os.remove(local_file_path)

    # Clear local silver directory for the next run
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

    schedule="*/3 * * * *",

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
