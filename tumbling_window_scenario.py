from pyspark.sql import SparkSession
from pyspark.sql.functions import window, col, countDistinct, approx_count_distinct
from pyspark.sql.types import StructType, StructField, StringType, TimestampType


"""
DAU(Daily Active Users) with Late Arrivals
You ingest mobile app events with schema (user_id, event_time, event_type).
Events can arrive late (up to 24 hours).
You need to compute DAU (unique users per day).
Ensure no double-counting and handle late arrivals correctly.
Questions:
How would you compute Daily Active Users (DAU) without double-counting?
How would you handle events that arrive late for yesterday’s date?
"""

# Here tumbling window can be used based on event time of 1 day to group events logically by day.

spark = SparkSession.builder \
    .appName("streaming_scenarios") \
    .getOrCreate()

schema = StructType([
    StructField("user_id", StringType(), True),
    StructField("event_time", TimestampType(), True),
    StructField("event_type", TimestampType(), True)
])

events = spark.readStream \
    .schema(schema) \
    .json("/Users/mypc/PycharmProjects/spark_streaming_scenarios/source_files/users_data")

#  To get the distinct users for a day, we are using approx_count_distinct based on user_id

dau = events \
    .withWatermark("event_time", "24 hours") \
    .groupBy(
    window(col("event_time"), "1 day")
    ) \
    .agg(approx_count_distinct("user_id").alias("daily_active_users"))

query = dau.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("checkpointLocation", "/Users/mypc/PycharmProjects/streaming_scenarios/checkpoint") \
    .start()

query.awaitTermination(60)


