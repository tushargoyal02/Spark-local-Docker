from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when

spark = SparkSession.builder.appName("s2_transform").getOrCreate()

df = spark.readStream.format("rate").option("rowsPerSecond", 2).load()


# when ( condtion, True).otherwise(false)
# STATELESS TRANSFORMATION
out=df.filter(col("value")%2==0 )\
    .withColumn("valueStatus", when(col("value")%15==0, "Very special value" ).otherwise("Not special") )

#Stateless transformation
# count() - stateful  
# out = (df.filter(col("value") % 2 == 0)
#          .withColumn("kind", when(col("value") % 10 == 0, "special").otherwise("normal"))
#          )


# print( out.explain() )
query = (out.writeStream
            .format("console")
            .outputMode("append")
            .option("truncate", False)
            .start())


'''
filter and withColumn look at one row at a time and need no memory of earlier rows. 
These are called stateless transformations.
'''

query.awaitTermination()