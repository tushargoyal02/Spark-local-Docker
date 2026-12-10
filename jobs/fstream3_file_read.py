from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("s3_files").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = (spark.readStream
        .schema("order_id INT, item STRING, qty INT")
        .option("header", True)
        .option("maxFilesPerTrigger", 1)
        .csv("/opt/jobs/input/orders/*"))

query = (df.writeStream
           .format("console")
           .outputMode("append")
           .start())

query.awaitTermination()



'''
mkdir -p jobs/input/orders jobs/staging


cat > jobs/staging/o1.csv <<'EOF'
order_id,item,qty
1,chai,2
2,samosa,1
EOF
mv jobs/staging/o1.csv jobs/input/orders/



cat > jobs/staging/o2.csv <<'EOF'
order_id,item,qty
3,chai,1
4,biscuit,5
5,chai,3
EOF
mv jobs/staging/o2.csv jobs/input/orders/



One file produced one batch, because of maxFilesPerTrigger = 1.
Each batch shows only the new file's rows. Batch 2 doesn't repeat the rows from o1.csv.
A file is read once. If you edit o1.csv afterward and save it, Spark ignores the change, because it already marked that file as done. Streaming sources are append-only.

'''