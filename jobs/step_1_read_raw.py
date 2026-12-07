from pyspark.sql import functions as F
from common import get_spark, read_orders_raw

spark = get_spark("step1-read-raw")
spark.sparkContext.setLogLevel("WARN")

raw = read_orders_raw(spark, starting="earliest", max_per_trigger=20)   # 20 msgs per batch so the console is readable
raw.printSchema()

readable = raw.select(
    F.col("key").cast("string").alias("key"),
    F.col("value").cast("string").alias("value"),
    "topic", "partition", "offset", "timestamp",
)

query = (readable.writeStream
         .format("console")
         .outputMode("append")
         .option("truncate", "false")
         .option("numRows", 20)
         .trigger(processingTime="5 seconds")
         .start())

query.awaitTermination()
