import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import (from_json, col, count,
                                   min as _min, max as _max)
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType

# "with" -> use a checkpoint, anything else -> no checkpoint
use_checkpoint = len(sys.argv) > 1 and sys.argv[1] == "with"

spark = (
    SparkSession.builder
    .appName("CheckpointDemo-" + ("with" if use_checkpoint else "without"))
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
    .option("startingOffsets", "latest")     # only used when there is NO checkpoint
    .load()
)

orders = (
    raw.select(from_json(col("value").cast("string"), schema).alias("o"))
       .select("o.*")
)

# Running summary of everything seen so far (this is "state")
summary = orders.agg(
    count("*").alias("orders_seen"),
    _min("order_id").alias("first_order_id"),
    _max("order_id").alias("last_order_id"),
)

writer = (
    summary.writeStream
    .format("console")
    .outputMode("complete")
    .trigger(processingTime="5 seconds")
)

if use_checkpoint:
    writer = writer.option("checkpointLocation", "/tmp/checkpoints/event2")

writer.start().awaitTermination()