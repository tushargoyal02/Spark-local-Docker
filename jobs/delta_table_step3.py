from pyspark.sql import SparkSession
from delta.tables import DeltaTable

spark = SparkSession.builder.appName("delta-3-update-delete").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

path = "/tmp/checkpoints/delta/users/"
dt = DeltaTable.forPath(spark, path)

#dt.update("id = 6", {"city": "'Mumbai'"})   # version 3
#dt.delete("id = 7")                         # version 4


#spark.read.format("parquet").load(path).orderBy("id").show()

spark.read.option("basePath", '/tmp/checkpoints/delta/orders_z')\
    .parquet("/tmp/checkpoints/delta/orders_z/part-00001-f045abe6-ad26-47e1-b5c4-e0fcf12b6edd-c000.snappy.parquet")\
        .show()


# part-00001-f045abe6-ad26-47e1-b5c4-e0fcf12b6edd-c000.snappy.parquet