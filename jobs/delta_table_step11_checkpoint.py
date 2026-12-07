
#delta_table_step11_checkpoint.py
'''


'''

import pyspark.sql.functions as F
from pyspark.sql import SparkSession
from delta.tables import DeltaTable
path = "/tmp/checkpoints/delta/ckpt_demo"

spark = SparkSession.builder.appName("delta-8-partition").getOrCreate()

for i in range(12):
    spark.createDataFrame([(i, "row")], ["id", "v"]).write.format("delta").mode("append").save(path)

DeltaTable.forPath(spark, path).history().select("version", "operation").show(20)