from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, count, sum as _sum, round as _round
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType

spark = (
    SparkSession.builder
    .appName("SimpleOrders")
    .config("spark.sql.shuffle.partitions", "3")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# What one order message looks like (matches the producer)
schema = StructType([
    StructField("order_id", LongType()),
    StructField("customer", StringType()),
    StructField("amount", DoubleType()),
])

# 1. Read from Kafka (value arrives as bytes)
raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka1:19092,kafka2:19092,kafka3:19092")
    .option("subscribe", "event2")
    .option("startingOffsets", "latest")
    .load()
)

# 2. Turn the JSON bytes into columns
orders = (
    raw.select(from_json(col("value").cast("string"), schema).alias("o"))
       .select("o.*")
)

# 3a. Print every order as it arrives
q1 = (
    orders.writeStream
    .format("console")
    .outputMode("append")
    .option("checkpointLocation", "/tmp/checkpoints/simple_raw")
    .start()
)

# 3b. Running total per customer
totals = (
    orders.groupBy("customer")
    .agg(count("*").alias("orders"), _round(_sum("amount"), 2).alias("total_amount"))
)

q2 = (
    totals.writeStream
    .format("console")
    .outputMode("complete")      # reprint the full table each batch
    .option("checkpointLocation", "/tmp/checkpoints/simple_totals")
    .trigger(processingTime="5 seconds")
    .start()
)

spark.streams.awaitAnyTermination()