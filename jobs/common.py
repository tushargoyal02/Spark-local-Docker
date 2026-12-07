from pyspark.sql import SparkSession, functions as F, types as T

# ---- cluster-wide settings -------------------------------------------------
KAFKA_BOOTSTRAP = "kafka1:19092,kafka2:19092,kafka3:19092"   # INTERNAL listeners (inside Docker network)
ORDERS_TOPIC = "orders"
SHARED = "/tmp/checkpoints"        # Docker volume mounted on master AND both workers = our "HDFS/S3"

# ---- the contract of an order event ---------------------------------------
ORDER_SCHEMA = T.StructType([
    T.StructField("order_id", T.StringType()),
    T.StructField("user_id", T.StringType()),
    T.StructField("product_id", T.StringType()),
    T.StructField("category", T.StringType()),
    T.StructField("price", T.DoubleType()),
    T.StructField("quantity", T.IntegerType()),
    T.StructField("country", T.StringType()),
    T.StructField("payment_method", T.StringType()),
    T.StructField("event_time", T.StringType()),   # arrives as ISO text; converted to timestamp later
])


def get_spark(app_name):
    return (SparkSession.builder.appName(app_name)
            .config("spark.sql.shuffle.partitions", "6")     # default 200 is absurd for a 4-core lab
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate())


def read_orders_raw(spark, starting="earliest", max_per_trigger=None):
    """Kafka topic -> streaming DataFrame with Kafka's fixed columns."""
    reader = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
              .option("subscribe", ORDERS_TOPIC)
              .option("startingOffsets", starting)
              .option("failOnDataLoss", "false"))
    if max_per_trigger:
        reader = reader.option("maxOffsetsPerTrigger", max_per_trigger)
    return reader.load()


def parse_orders(raw):
    """Raw Kafka rows -> (valid_orders, bad_records)."""
    parsed = (raw
              .select(F.col("value").cast("string").alias("raw_json"),
                      F.col("timestamp").alias("kafka_ts"))
              .withColumn("o", F.from_json("raw_json", ORDER_SCHEMA))   # bad JSON -> o is NULL (no crash)
              .select("raw_json", "kafka_ts", "o.*")
              .withColumn("event_time", F.to_timestamp("event_time")))

    # coalesce(..., False): a NULL condition must count as "not valid", otherwise the row
    # would fall into NEITHER the valid nor the bad bucket and vanish silently.
    is_valid = F.coalesce(
        F.col("order_id").isNotNull() & F.col("user_id").isNotNull()
        & F.col("event_time").isNotNull()
        & (F.col("price") > 0) & (F.col("quantity") > 0),
        F.lit(False))

    valid = (parsed.where(is_valid)
             .drop("raw_json")
             .withColumn("amount", F.round(F.col("price") * F.col("quantity"), 2)))

    bad = (parsed.where(~is_valid)
           .select("raw_json", "kafka_ts",
                   F.when(F.col("order_id").isNull(), "unparseable_or_missing_fields")
                    .otherwise("business_rule_failed").alias("reason")))
    return valid, bad


# Small "dimension table". In production this would be spark.read.jdbc(...) or a Parquet/Delta table.
PRODUCT_CATALOG = [
    ("p-001", "Wireless Earbuds", 31.0), ("p-002", "Phone Case", 3.0),
    ("p-003", "Running Shoes", 40.0),    ("p-004", "Coffee Beans 1kg", 11.0),
    ("p-005", "Yoga Mat", 12.0),         ("p-006", "Smart Watch", 120.0),
    ("p-007", "Denim Jacket", 35.0),     ("p-008", "Protein Powder", 22.0),
    ("p-009", "Gaming Laptop", 1100.0),
]


def clean_orders(valid, watermark="10 minutes"):
    """Remove duplicate deliveries. State is kept only for `watermark` worth of event time."""
    return (valid
            .withWatermark("event_time", watermark)
            .dropDuplicates(["order_id", "event_time"]))
