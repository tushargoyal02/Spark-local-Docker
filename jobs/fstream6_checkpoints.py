'''
Goal: make a stream remember where it stopped, so a restart doesn't lose or repeat data.

In the chai stall story, the helper has a notebook with three kinds of notes:

"I'm about to read slips up to #4." Written before working.
"Batch 3 is done." Written after working.
A copy of the blackboard totals (chai: 6, samosa: 5). That's the state.

If the power goes out, the helper opens the notebook and carries on from there. That notebook is the checkpoint.

If the power goes out, the helper opens the notebook and carries on from there. That notebook is the checkpoint.


print("""
+------------+--------------------------------------------------------------------------+-----------------------------+
| metadata   | Description                                                              | Notebook's Name             |
+------------+--------------------------------------------------------------------------+-----------------------------+
| offsets/   | One file per batch, written BEFORE processing: which data this batch     | About to read up to slip #4 |
|            | will read                                                                 |                             |
| commits/   | One file per batch, written AFTER it finishes                            | Batch 3 done                |
| sources/   | The source's own log (for file sources: which files were seen)            | Slips already read          |
| state/     | Aggregation memory, from Step 4                                          | Copy of the blackboard      |
+------------+--------------------------------------------------------------------------+-----------------------------+
""")

Crash rule: if offsets/5 exists but commits/5 doesn't, Spark knows batch 5 was interrupted and reruns it with exactly the same data. That's how nothing is lost. Combined with a sink that handles repeats safely (like Delta, later), you get exactly-once results.


'''


from pyspark.sql import SparkSession
from pyspark.sql.functions import sum as sum_

spark = (SparkSession.builder.appName("s6_checkpoint")
           .config("spark.sql.shuffle.partitions", 4)
           .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

df = (spark.readStream
        .schema("order_id INT, item STRING, qty INT")
        .option("header", True)
        .option("maxFilesPerTrigger", 1)
        .csv("/opt/jobs/input/orders"))

totals = df.groupBy("item").agg(sum_("qty").alias("total_qty"))

query = (totals.writeStream
           .format("console")
           .outputMode("complete")
           .option("checkpointLocation", "/tmp/checkpoints/s6")
           .start())

query.awaitTermination()


'''
docker exec spark-master cat /tmp/checkpoints/s6/offsets/1
read above file

now if we move the third file after stopping stream and start it it will read
only the new file


docker exec spark-master rm -rf /tmp/checkpoints/s6
if we delete it spark don't have memory hence 



print("""
+---------------------------------------------------------+--------------------------------------------------------------------------------------------------+
| Rule                                                    | Why                                                                                              |
+---------------------------------------------------------+--------------------------------------------------------------------------------------------------+
| One checkpoint folder per query                        | Two queries sharing one will corrupt each other                                                |
| The path must be visible to all executors               | They write the state files                                                                      |
| Don't change the query's logic with an old checkpoint   | A different groupBy, for example, no longer matches the saved state and can fail or give wrong    |
|                                                         | results. Use a new checkpoint folder if the logic changes.                                       |
| shuffle.partitions is locked in                         | Changing it after the checkpoint exists is ignored, because the state is already split into 4.  |
|                                                         | That's why we set 4 at the start in Step 4.                                                      |
| Never edit checkpoint files by hand                    | They are Spark's internal format                                                                 |
+---------------------------------------------------------+--------------------------------------------------------------------------------------------------+
""")


'''