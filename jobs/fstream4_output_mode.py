

from pyspark.sql import SparkSession
from pyspark.sql.functions import sum


spark = SparkSession.builder.appName("s3_complete")\
    .config("spark.sql.shuffle.partitions", 4).getOrCreate()

spark.sparkContext.setLogLevel("WARN")

df = (spark.readStream
        .schema("order_id INT, item STRING, qty INT")
        .option("header", True)
        .option("maxFilesPerTrigger", 1)
        .csv("/opt/jobs/input/orders/*"))


total=df.groupBy("item").agg( sum( df["qty"] ).alias("total_quantity") )

query = (total.writeStream
           .format("console")
           .outputMode("update")
           .start())

query.awaitTermination()

'''
-------------------------------------------
Batch: 0
-------------------------------------------
+------+--------------+
|  item|total_quantity|
+------+--------------+
|  chai|             2|
|samosa|             4|
| kacho|             2|
+------+--------------+

-------------------------------------------
Batch: 1
-------------------------------------------
+--------+--------------+
|    item|total_quantity|
+--------+--------------+
|    chai|            22|
|  samosa|             4|
|coldrink|            10|
|   kacho|             2|
+--------+--------------+


'''






'''
-------------------------------------------
Batch: 0
-------------------------------------------
+------+--------------+
|  item|total_quantity|
+------+--------------+
|  chai|             2|
|samosa|             1|
+------+--------------+

-------------------------------------------
Batch: 1
-------------------------------------------
+--------+--------------+
|    item|total_quantity|
+--------+--------------+
|coldrink|            10|
|sandwich|            20|
+--------+--------------+

-------------------------------------------
Batch: 2
-------------------------------------------
+------+--------------+
|  item|total_quantity|
+------+--------------+
|samosa|             5|
|  chai|             4|
| kacho|             2|
+------+--------------+



'''