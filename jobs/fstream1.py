
'''
You run a chai stall.

Batch way: at night you open the notebook and count all the orders from the day. You get the answer once a day, and it is already late.
Streaming way: a helper keeps counting as orders arrive, so at any moment you know how many chais were sold.

Spark Structured Streaming works like the helper, but with a trick called micro-batching. 
Every few moments Spark takes the new orders that arrived, processes them as a small batch, updates the result, and waits for the next lot.


print("""
+-----------------------------------------------+----------------+--------------------------------------------------------------------------+
| CHAI STALL EXAMPLE                             | SPARK TERM     | MEANING                                                                  |
+-----------------------------------------------+----------------+--------------------------------------------------------------------------+
| Orders arriving at the chai stall              | Source         | Where data comes from (Rate, Files, Kafka, Delta)                        |
+-----------------------------------------------+----------------+--------------------------------------------------------------------------+
| The helper's counting rule                     | Transformation | Operations performed on data (select, filter, groupBy)                   |
+-----------------------------------------------+----------------+--------------------------------------------------------------------------+
| Blackboard where the result is shown           | Sink           | Where results go (Console, Delta, Kafka)                                 |
+-----------------------------------------------+----------------+--------------------------------------------------------------------------+
| "Count every 5 seconds"                        | Trigger        | How often a micro-batch runs                                              |
+-----------------------------------------------+----------------+--------------------------------------------------------------------------+
| Helper's bookmark ("Counted up to order 120")  | Checkpoint     | Saves progress so the stream can restart after failure                   |
+-----------------------------------------------+----------------+--------------------------------------------------------------------------+
| "Show everything or only what changed?"        | Output Mode    | Defines how results are written (Append, Update, Complete)              |
+-----------------------------------------------+----------------+--------------------------------------------------------------------------+
""")


'''
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("s1_rate_console").getOrCreate()
spark.sparkContext.setLogLevel("WARN")          # hide noisy INFO logs

# timestap, value               1             2            3
df = spark.readStream.format("rate").option("rowsPerSecond", 5).load()   # SOURCE

# sink -> console, delta, kafka
query = (df.writeStream                                                  # SINK
           .format("console")
           .outputMode("append")
           .start())

query.awaitTermination()                        # keep the app alive


'''
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --total-executor-cores 2 --executor-memory 512m \
  --conf spark.eventLog.enabled=true \
  --conf spark.eventLog.dir=/tmp/spark-events \
  /opt/jobs/s1_rate_console.py




docker logs -f spark-master          # master accepting your app
docker logs -f spark-worker-1        # executor launched here
docker exec spark-worker-1 ls /opt/spark/work   # per-app executor folders


table = """
URL                         | What to look at
----------------------------|------------------------------------------------------------
http://localhost:8081       | Running Applications shows s1_rate_console with 2 cores.
                            | Click the app ID, then the Application Detail UI link.

http://localhost:4040       | Structured Streaming tab: query name, input rate and process
                            | rate graphs, and batch duration.

4040 -> Jobs tab            | A new tiny job appears every micro-batch. Job count keeps
                            | growing, showing the micro-batch idea in action.

4040 -> Executors tab        | Two cores in use, and your executors are alive.

http://localhost:8082/8083   | Which worker is running your executor (cores used 2/2
                            | on one worker).

http://localhost:18080      | After you stop with Ctrl+C, port 4040 disappears, but
                            | the finished app stays here.
"""

print(table)



It only describes the job. .writeStream and its options do nothing until you call .start(). 
That call launches the background loop and returns at once.


checkpointLocation is required for real jobs. It's the stream's memory (offsets and commits). One checkpoint folder per query, never shared between two streams, and never deleted while you keep the target table.


Choose the sink with .format(). Delta, console, Kafka and files are the common ones. The console sink is for learning only.

outputMode decides what is written each batch. append writes new rows only and is what we use for ingestion. complete and update are for aggregations.

trigger decides how often a batch runs.
Default: the next batch starts as soon as the last one ends.
processingTime="5 seconds": a fixed interval.
availableNow=True: process everything available, then stop. Good for backfills and scheduled catch-up jobs.

Keep the script alive. Use q.awaitTermination() or the stream dies when the script ends. Use q.stop() to stop it cleanly.



'''