from pyspark.sql import SparkSession
import time

spark=SparkSession.builder.appName("jjikl").getOrCreate()
sc=spark.sparkContext


df=spark.range(1,1000_0000)
time.sleep(10)
print("Total rows:", df.count() )
time.sleep(16)
spark.stop()