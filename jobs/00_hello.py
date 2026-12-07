import time

# pyspark -> SparkSQL  -> connection SparkSession
from pyspark.sql import SparkSession

# object -> dataframe, spark sql, ml

spark=SparkSession.builder.appName('hello3').getOrCreate()

print("Spark Session :", spark.version)

print("App Name", spark.sparkContext.appName)

spark.stop()


