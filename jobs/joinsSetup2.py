import time
from pyspark.sql import SparkSession, functions as F


spark = (
    SparkSession.builder
    .appName("L2a-joins-basics")
    .config("spark.executor.memory", "600m")
    .config("spark.sql.adaptive.enabled", "false")   # AQE off: Spark does exactly what we ask
    .config("spark.sql.shuffle.partitions", "8")     # 8 tasks after a shuffle (default 200)
    .getOrCreate()
)
sc = spark.sparkContext


def title(text):
    print("\n" + "=" * 70 + f"\n{text}\n" + "=" * 70)

threshold=spark.conf.get("spark.sql.autoBroadcastJoinThreshold")
print( "$$$$$$$ -------- $$$$")
print(threshold)


title("PART 2: JOIN STRATEGIES  (BIG orders x SMALL customers)")

# customer and order dataframe
customers = (spark.range(0, 10000)
    .withColumnRenamed("id", "customer_id")
    .withColumn("city", F.expr(
        "element_at(array('Pune','Delhi','Mumbai','Chennai','Kolkata'), cast(customer_id % 5 as int) + 1)")))

orders = (spark.range(0, 3_000_000, numPartitions=8)
    .withColumnRenamed("id", "order_id")
    .withColumn("customer_id", (F.rand(seed=1) * 1000).cast("int"))
    .withColumn("amount", F.round(F.rand(seed=2) * 500, 2)))

#customers.show()

# # customers.show(2)
# # orders.show(2)
# # print("orders (BIG):", orders.count(), "rows | customers (SMALL):", customers.count(), "rows")

# def revenue_by_city(joined):
#     return joined.groupBy("city").agg(F.sum("amount").alias("revenue"))


df=customers.join(orders, on="customer_id", how="inner")
df.explain()
df.write.format("noop").mode("overwrite").save()

# #spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")        # -1 = never broadcast

# df=orders.join(customers.hint("SHUFFLE_HASH"), on="customer_id", how="inner")
# df.explain()
# df.write.format("noop").mode("overwrite").save()


# # ---- 2.1 Sort-Merge Join (force it by disabling broadcast) ----
# # df.join(df2, "col")
# # title("2.1 SORT-MERGE JOIN  (expect SortMergeJoin + Exchange + Sort on BOTH sides)")
# # spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")        # -1 = never broadcast
# # q1 = revenue_by_city(orders.join(customers, "customer_id"))
# # q1.explain()
# #t1 = run("J1: SORT-MERGE join", q1)



# # spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")        # -1 = never broadcast

# # title("2.5 SHUFFLE HASH JOIN (hint) and BROADCAST NESTED LOOP JOIN (non-equal join)")
# # orders.join(customers.hint("shuffle_hash"), "customer_id", how="left_outer").explain()
# # print("--- non-equal condition -> expect BroadcastNestedLoopJoin ---")
# # #emp.join(dept, emp.dept_id < dept.dept_id).explain()
time.sleep(120)
