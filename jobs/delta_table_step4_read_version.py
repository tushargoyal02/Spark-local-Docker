from pyspark.sql import SparkSession
from delta.tables import DeltaTable

spark = SparkSession.builder.appName("delta-4-timetravel").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

path = "/tmp/checkpoints/delta/users"

for v in [0, 1, 2,3,4]:
    print(f"--- version {v} ---")
    spark.read.format("delta").option("versionAsOf", v).load(path).orderBy("id").show()


# here i am printing the history with spark session with the path
# DeltaTable.forPath(spark, path).history() \
#     .select("version", "operation", "operationParameters").show(truncate=False)


spark.sql("Describe history delta.`/tmp/checkpoints/delta/users`").show()
DeltaTable.forPath(spark, path).history().show()

#DeltaTable.forPath(spark, path).history().show(truncate=False)