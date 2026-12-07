from pyspark.sql import SparkSession
from pyspark.sql.functions import (from_json, col, window, count,
                                   sum as _sum, round as _round)
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType

spark = (
    SparkSession.builder
    .appName("WindowedOrders")
    .config("spark.sql.shuffle.partitions", "3")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("order_id", LongType()),
    StructField("customer", StringType()),
    StructField("amount", DoubleType()),
])

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka1:19092,kafka2:19092,kafka3:19092")
    .option("subscribe", "event2")
    .option("startingOffsets", "latest")
    .load()
)

# Parse the JSON, and keep Kafka's message timestamp as our event time
orders = (
    raw.select(
        from_json(col("value").cast("string"), schema).alias("o"),
        col("timestamp").alias("event_time"),
    )
    .select("o.*", "event_time")
)

# 30-second windows per customer, tolerating data up to 1 minute late
windowed = (
    orders
    .withWatermark("event_time", "1 minute")
    .groupBy(window("event_time", "30 seconds"), "customer")
    .agg(
        count("*").alias("orders"),
        _round(_sum("amount"), 2).alias("revenue"),
    )
)

query = (
    windowed.writeStream
    .format("console")
    .outputMode("update")                       # print only rows that changed
    .option("truncate", "false")
    .option("numRows", 30)
    .option("checkpointLocation", "/tmp/checkpoints/windowed")
    .trigger(processingTime="10 seconds")
    .start()
)
query.awaitTermination()