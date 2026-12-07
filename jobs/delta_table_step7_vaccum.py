from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("delta-6b-vacuum").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")  # lab only
path = "/tmp/checkpoints/delta/users"
t = f"delta.`{path}`"

spark.sql(f"VACUUM {t} RETAIN 0 HOURS DRY RUN").show(truncate=False)   # preview
spark.sql(f"VACUUM {t} RETAIN 0 HOURS")                                # delete

spark.read.format("delta").load(path).orderBy("id").show()             # current version still works
try:
    spark.read.format("delta").option("versionAsOf", 1).load(path).show()
except Exception as e:
    print("TIME TRAVEL BROKEN:", str(e).splitlines()[0])