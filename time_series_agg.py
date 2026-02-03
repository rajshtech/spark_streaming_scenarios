from tkinter.ttk import Treeview

from pyspark.sql.connect.session import SparkSession
from pyspark.sql.functions import col, window, avg
from pyspark.sql.types import StructType, StructField, StringType, TimestampType

spark = SparkSession \
    .builder \
    .appName("time-based-agg-with-late-arrivals") \
    .getOrCreate()

schema = StructType([
    StructField("device_id", StringType(), True),
    StructField("reading_time", TimestampType(), True),
    StructField("temperature", StringType(), True)
])

source_stream_df = spark \
    .readStream \
    .format("kafka") \
    .option("subscribe", "iot_temperature") \
    .load()

sensor_readings = source_stream_df.selectExpr("CAST(value as STRING)") \
    .selectExpr(
    "split(value, ',')[0] as device_id",
            "to_timestamp(split(value, ',')[1]) as reading_time",
            "cast(split(value, ',')[2] as double) as temperature"
)


avg_temp = sensor_readings \
    .withWatermark("event_window", "15 minutes") \
    .groupBy(
    col("device_id"),
    window(col("reading_time"), "5 minutes", "1 minute")
) \
    .agg(avg("temperature").alias("avg_temperature"))

avg_temp.writeStream.outputMode("append").format("console").start()

