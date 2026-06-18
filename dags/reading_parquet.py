from pyspark.sql import SparkSession

# Initialize your Spark Session
spark = SparkSession.builder \
    .appName("ReadParquet") \
    .getOrCreate()


# Option 2: Using the standard format method
df = spark.read.format("parquet").load("../data/ball_to_ball.snappy.parquet")

# View the contents of the DataFrame
df.show()
