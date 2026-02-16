from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, session_window, unix_timestamp, avg, max, min, expr, array_contains
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DoubleType, IntegerType

"""
    # Get the users who purchased items within 5-minute gap from the item view with 30 min late arrival and calculate the purchase duration.

    # Calculate the daily average session duration that user spent.
"""


def session_window_scenario():
    spark = SparkSession.builder \
        .master("local[*]") \
        .appName("SessionWindowScenario") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .config("spark.sql.streaming.checkpointLocation", "/tmp/spark_streaming_scenarios/checkpoint/session") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    # Define schema for incoming JSON data
    schema = StructType([
        StructField("timestamp", TimestampType(), True),
        StructField("user_id", StringType(), True),
        StructField("action", StringType(), True),
        StructField("product", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("quantity", IntegerType(), True)
    ])

    # Read from Kafka
    df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "user-activity") \
        .option("startingOffsets", "earliest") \
        .load()
    spark.conf.set("spark.sql.streaming.statefulOperator.checkCorrectness.enabled", "false")

    parsed_df = df.select(
        from_json(col("value").cast("string"), schema).alias("data")
    ).select("data.*")

    base_session_df = parsed_df.withWatermark(
        "timestamp",
        "30 minutes"
    ).groupBy(
        col("user_id"),
        session_window(col("timestamp"), "5 minutes")
    ).agg(
        min("timestamp").alias("start_time"),
        max("timestamp").alias("end_time"),
        expr("collect_set(action)").alias("actions")
    ).withColumn(
        "session_duration",
        (unix_timestamp(col("end_time")) - unix_timestamp(col("start_time")))
    )

    purchased_users = base_session_df.filter(
        array_contains(col("actions"), "view") &
        array_contains(col("actions"), "purchase")
    )


    avg_session_df = base_session_df.withColumn(
        "session_date",
        col("session_window.start").cast("date")
    ).groupBy(
        col("user_id"), col("session_date")
    ).agg(
        avg("session_duration").alias("avg_session_duration")
    )

    query2 = purchased_users.writeStream \
        .outputMode("complete") \
        .format("console") \
        .start()
    query3 = avg_session_df.writeStream \
        .outputMode("complete") \
        .format("console") \
        .start()

    query2.awaitTermination(60)
    query3.awaitTermination(60)

if __name__ == "__main__":
    session_window_scenario()


