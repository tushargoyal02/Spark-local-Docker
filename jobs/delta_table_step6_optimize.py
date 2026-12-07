from pyspark.sql import SparkSession
from delta.tables import DeltaTable

spark = SparkSession.builder.appName("delta-6a-optimize").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

path = "/tmp/checkpoints/delta/users"
n_files = lambda: len(spark.read.format("delta").load(path).inputFiles())

print("active files before:", n_files())
DeltaTable.forPath(spark, path).optimize().executeCompaction().show(truncate=False)
print("active files after:", n_files())