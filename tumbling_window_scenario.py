from pyspark.sql import SparkSession
from pyspark.sql.functions import window, col, countDistinct, approx_count_distinct
from pyspark.sql.types import StructType, StructField, StringType, TimestampType


"""
compute the DAU(daily active users) and handle the events that arrive late yesterday’s date.
"""
spark = SparkSession.builder \
    .master("local[*]") \
    .appName("TumblingWindowScenario") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
    .getOrCreate()

schema = StructType([
    StructField("user_id", StringType(), True),
    StructField("event_time", TimestampType(), True),
    StructField("event_type", TimestampType(), True)
])

source_df = spark.readStream \
    .schema(schema) \
    .json("/Users/mypc/PycharmProjects/spark_streaming_scenarios/source_files/users_data")

daily_active_users_df = source_df \
    .withWatermark("event_time", "24 hours") \
    .groupBy(
    window(col("event_time"), "1 day")
    ) \
    .agg(approx_count_distinct("user_id").alias("daily_active_users"))

query = daily_active_users_df.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("checkpointLocation", "/Users/mypc/PycharmProjects/streaming_scenarios/checkpoint") \
    .start()

query.awaitTermination(60)


