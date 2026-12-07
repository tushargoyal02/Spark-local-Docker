from pyspark.sql import SparkSession


'''
schema enforcement and evolution

Delta checks every write against the table's schema, so a bad write is 
rejected before any file is written. When you really do want a new column, you opt in explicitly, 
and Delta records the schema change in the log.


NULLs: the old rows show NULL for age. Delta did not rewrite the old parquet files. They simply don't contain that column, so Spark fills it with NULL when reading. Adding a column is a metadata change, not a data rewrite, so it's cheap.
Schema belongs to a version: reading version 5 still gives the original 3 columns.

'''


spark = SparkSession.builder.appName("delta-7-schema").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

path = "/tmp/checkpoints/delta/users"
new = spark.createDataFrame([(7, "Isha", "Goa", 29)], ["id", "name", "city", "age"])

try:
    new.write.format("delta").mode("append").save(path)            # enforcement
except Exception as e:
    print(" ----------- $$$$$$$$$$ ------- $$$$$$ -----")
    print("REJECTED:", str(e).splitlines()[0])



# ------ Here we are changind schema
new.write.format("delta").mode("append").option("mergeSchema", "true").save(path)   # evolution

spark.read.format("delta").load(path).orderBy("id").show()
print("columns at version 5:", spark.read.format("delta").option("versionAsOf", 5).load(path).columns)