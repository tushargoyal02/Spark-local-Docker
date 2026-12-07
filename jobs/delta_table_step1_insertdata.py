from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("delta-1-create-delta_Table").getOrCreate()

path = "/tmp/checkpoints/delta/users"   # shared volume: master + both workers

df = spark.createDataFrame(
    [(1, "Asha", "Pune"), (2, "Ravi", "Delhi"), (3, "Meena", "Chennai"),
     (4, "xyz", "Pune"), (5, "def", "Delhi"), (6, "abc", "Chennai")],
    ["id", "name", "city"])


#df.write.format("parquet").save(path)

df.write.format("delta").mode("overwrite").save(path)

# # table read
spark.read.format("delta").load(path).show()

# part-00000-2741ce5d-aafe-4c19-89d7-d3d4dca1815d-c000.snappy.parquet
# part-00001-503ba7a4-3cf2-4ed8-87aa-f2706f3e82e6-c000.snappy.parquet