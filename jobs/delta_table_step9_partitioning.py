

'''

When a query says WHERE city = 'Pune', Spark opens only the Pune drawer. This is called partition pruning. The log lists each file's city, so Spark decides this without opening any file.

It also makes whole-partition work cheap. You can reload one day's data, or delete one day, without touching the rest. That is also how a backfill of one day is usually done.

3. How much impact? (illustrative numbers)

An orders table with 3 years of daily data, about 1 GB per day, is roughly 1 TB. The query is "yesterday's revenue".

No partition	Partitioned by order_date
Data read	     Up to the whole 1 TB if yesterday's rows are spread across files	    About 1 GB (one folder)
Spark tasks       	Thousands	                         About 8
Time at roughly 1 GB/s      	Around 17 minutes	     Around 1 second


Can I partition an existing Delta table?

Yes, but not in place. There is no ALTER that moves files into folders. The files already sit in one flat folder,
 and the table's metadata fixes the partition columns. You have to rewrite the table once:

 df = spark.read.format("delta").load(path)
df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("city").save(path)

How OPTIMIZE works on a partitioned table

A parquet file can hold rows of only one partition, so OPTIMIZE compacts inside each folder separately. It never mixes folders.
Folder	Files before	After OPTIMIZE
city=Pune	8 small files	1 file
city=Delhi	5 small files	1 file
city=Mumbai	1 file	1 file (nothing to merge)



'''



from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("delta-8-partition").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

path = "/tmp/checkpoints/delta/users_part"

df = spark.createDataFrame(
    [(1, "Asha", "Pune"), (2, "Ravi", "Delhi"), (3, "Meena", "Pune"),
     (4, "Kiran", "Mumbai"), (5, "Zoya", "Delhi"), (6, "Tara", "Pune")],
    ["id", "name", "city"])

df.write.format("delta").mode("overwrite").partitionBy("city").save(path)

t = spark.read.format("delta").load(path)
t.where("city = 'Pune'").show()
t.where("city = 'Pune'").explain()
print("all rows:", t.count())