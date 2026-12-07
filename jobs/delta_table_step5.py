from pyspark.sql import SparkSession
from delta.tables import DeltaTable

spark = SparkSession.builder.appName("delta-5-merge").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

path = "/tmp/checkpoints/delta/users"

updates = spark.createDataFrame([(2, "Ravi", "Bangalore"), (6, "Tara", "Kolkata")],
                                ["id", "name", "city"])

(DeltaTable.forPath(spark, path).alias("t")
    .merge(updates.alias("s"), "t.id = s.id")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute())

spark.read.format("delta").load(path).orderBy("id").show()