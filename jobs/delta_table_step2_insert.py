from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("delta-2-append").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

path = "/tmp/checkpoints/delta/users"

# new = spark.createDataFrame([(4, "Kiran4", "Mumbai"), (5, "Zoya5", "Pune")],
#                             ["id", "name", "city"])

# new.write.format("delta").mode("append").save(path)

# spark.read.format("delta").load(path).orderBy("id").show()


new = spark.createDataFrame([(50, "raju", "Mumbai"), (51, "rama", "Pune"),
                             ],
                            ["id", "name", "city"])

#(22,"nirbhay", "goa"), (23,"raj", "jodhpur")
new.write.format("delta").mode("append").save(path)

spark.read.format("delta").load(path).orderBy("id").show()



# overwrite on parquet
# new files ki aayenge ( purani file hath jayengi)
#new.write.format("parquet").mode("overwrite").save(path)
#spark.read.format("parquet").load(path).show()