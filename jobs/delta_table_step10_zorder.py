
'''
Every add line in the log stores each file's min and max for its columns.
 When you filter, Spark compares your value with those ranges and skips any file that can't contain it. A file with a from 0 to 20 can't hold a = 50,
 so it is never opened. You saw those stats in Step 1.

 

'''

import pyspark.sql.functions as F
from pyspark.sql import SparkSession
from delta.tables import DeltaTable

spark = SparkSession.builder.appName("delta-9b-minmax").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
path = "/tmp/checkpoints/delta/orders_z"

cats = ["Grocery", "Fashion", "Electronics", "Books"]
locs = ["Pune", "Delhi", "Mumbai", "Chennai", "Kolkata"]
rows = [(1000 + i, cats[i % 4], (i * 37) % 100 * 10 + 99, locs[(i * 3) % 5], i % 7 + 1) for i in range(1, 40)]
df = spark.createDataFrame(rows, ["order_no", "category", "price", "location", "qty"])
df.show(40)

df.repartition(4).write.format("delta").mode("overwrite").save(path)


# to find the min max value from the data
def minmax(title):
    print(title)
    (spark.read.format("delta").load(path)
        .groupBy(F.regexp_extract(F.input_file_name(), r"part-(\d+)", 1).alias("file"))
        .agg(F.count("*").alias("rows"),
             F.min("order_no").alias("ord_min"), F.max("order_no").alias("ord_max"),
             F.min("price").alias("price_min"), F.max("price").alias("price_max"),
             F.min("location").alias("loc_min"), F.max("location").alias("loc_max"))
        .orderBy("file").show())


spark.read.format("delta").load(path).filter(F.col("order_no")==1015).show()

minmax("Before` z-order")
#spark.read.format("delta").load(path).show()

# size of optimize is 1 GB making for 4KB for the checking
spark.conf.set("spark.databricks.delta.optimize.maxFileSize", "2000")   # lab only: forces several tiny files
DeltaTable.forPath(spark, path).optimize().executeZOrderBy("order_no")



#DeltaTable.forPath(spark, path).optimize().executeCompaction()
minmax("AFTER z-order")

spark.read.format("delta").load(path).filter(F.col("order_no")==1015).show()



# read the ordered file at delta_table_step3.py