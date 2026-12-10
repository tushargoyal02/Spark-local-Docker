
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("s1_rate_console").getOrCreate()
spark.sparkContext.setLogLevel("WARN")          # hide noisy INFO logs

df = spark.readStream.format("rate").option("rowsPerSecond", 2).load()   # SOURCE

query = (df.writeStream                                                  # SINK
           .format("console")
           .trigger(processingTime="5 seconds")
           .start())

query.awaitTermination()  


# trigger
# python, sql, snowflake uska interview 