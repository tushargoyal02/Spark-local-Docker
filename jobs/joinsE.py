# =====================================================================
# LAB 2a - Joins from basics: join TYPES, join STRATEGIES, Broadcast join
# Standalone (no common.py needed).
#
# Run  : ./run.sh 02a_joins_basics.py
# Watch: http://localhost:4040/SQL/     (plan graph - best tab for joins)
#        http://localhost:4040/stages/  (shuffle read / write per stage)
#        http://localhost:4040/jobs/    (jobs + DAG)
#        After it ends: http://localhost:18080 (History Server)
# =====================================================================
import time
from pyspark.sql import SparkSession, functions as F

# ---------------------------------------------------------------------
# STEP 0: SparkSession
# ---------------------------------------------------------------------
# --master and --conf spark.driver.host come from run.sh, so they are NOT set here.
# NOTE: anything set in code overrides run.sh. Executor memory must be >= 512m.
spark = (
    SparkSession.builder
    .appName("L2a-joins-basics")
    .config("spark.executor.memory", "600m")
    .config("spark.sql.adaptive.enabled", "false")   # AQE off: Spark does exactly what we ask
    .config("spark.sql.shuffle.partitions", "8")     # 8 tasks after a shuffle (default 200)
    .getOrCreate()
)
sc = spark.sparkContext
# sc.setLogLevel("WARN")
print("Spark", spark.version, "| master:", sc.master, "| default parallelism:", sc.defaultParallelism)


def title(text):
    print("\n" + "=" * 70 + f"\n{text}\n" + "=" * 70)


# def run(label, df):
#     """Run the whole query without collecting output; label shows in the UI (Jobs/SQL tabs)."""
#     sc.setJobDescription(label)
#     t = time.time()
#     df.write.format("noop").mode("overwrite").save()
#     dt = time.time() - t
#     print(f">>> {label:<40} {dt:6.2f} s")
#     return dt


# # ---------------------------------------------------------------------
# # PART 1: Join TYPES (which rows come out) - tiny tables, read every row
# # ---------------------------------------------------------------------
# title("PART 1: JOIN TYPES")
# emp = spark.createDataFrame(
#     [(1, "Asha", 10), (2, "Ravi", 20), (3, "Meena", 30), (4, "John", 99)],
#     ["emp_id", "name", "dept_id"])
# dept = spark.createDataFrame(
#     [(10, "Sales"), (20, "HR"), (40, "Finance")],
#     ["dept_id", "dept_name"])
# print("emp (Meena=30 and John=99 have no department):"); emp.show()
# print("dept (Finance=40 has no employee):"); dept.show()

# for how, expect in [
#     ("inner",     "only matches: Asha-Sales, Ravi-HR"),
#     ("left",      "all 4 employees; Meena, John get null dept_name"),
# #     # ("right",     "all 3 departments; Finance has null employee columns"),
# #     # ("full",      "everything from both sides: 5 rows"),
# #     # ("left_semi", "employees WITH a match (left columns only): Asha, Ravi"),
# #     # ("left_anti", "employees with NO match: Meena, John"),
# ]:
#     sc.setJobDescription(f"1: {how} join")
#     print(f"--- {how.upper()} join  -> expect: {expect}")
#     emp.join(dept, "dept_id", how).show()

# sc.setJobDescription("1: cross join")
# print("--- CROSS join -> expect 4 x 3 = 12 rows:", emp.crossJoin(dept).count())

# # ---------------------------------------------------------------------
# # PART 2: Join STRATEGIES (how Spark executes the join)
# # ---------------------------------------------------------------------
title("PART 2: JOIN STRATEGIES  (BIG orders x SMALL customers)")

customers = (spark.range(0, 1000)
    .withColumnRenamed("id", "customer_id")
    .withColumn("city", F.expr(
        "element_at(array('Pune','Delhi','Mumbai','Chennai','Kolkata'), cast(customer_id % 5 as int) + 1)")))

orders = (spark.range(0, 3_000_000, numPartitions=8)
    .withColumnRenamed("id", "order_id")
    .withColumn("customer_id", (F.rand(seed=1) * 1000).cast("int"))
    .withColumn("amount", F.round(F.rand(seed=2) * 500, 2)))

print("orders (BIG):", orders.count(), "rows | customers (SMALL):", customers.count(), "rows")


def revenue_by_city(joined):
    return joined.groupBy("city").agg(F.sum("amount").alias("revenue"))


# # ---- 2.1 Sort-Merge Join (force it by disabling broadcast) ----
# title("2.1 SORT-MERGE JOIN  (expect SortMergeJoin + Exchange + Sort on BOTH sides)")
# spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")        # -1 = never broadcast
# q1 = revenue_by_city(orders.join(customers, "customer_id"))
# q1.explain()
# t1 = run("J1: SORT-MERGE join", q1)

# # ---- 2.2 Broadcast Hash Join via hint ----
# title("2.2 BROADCAST HASH JOIN, hint  (expect BroadcastHashJoin + BroadcastExchange)")
# q2 = revenue_by_city(orders.join(F.broadcast(customers), "customer_id"))
# q2.explain()
# t2 = run("J2: BROADCAST join (hint)", q2)

# # ---- 2.3 Auto broadcast ----
# title("2.3 AUTO BROADCAST  (threshold 10 MB, no hint)")
# spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))
# q3 = revenue_by_city(orders.join(customers, "customer_id"))
# q3.explain()
# t3 = run("J3: AUTO broadcast (10MB threshold)", q3)

# # ---- 2.4 SQL hint ----
# title("2.4 BROADCAST via SQL hint  /*+ BROADCAST(c) */")
# orders.createOrReplaceTempView("orders")
# customers.createOrReplaceTempView("customers")
# spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
# q4 = spark.sql("""
#     SELECT /*+ BROADCAST(c) */ c.city, SUM(o.amount) AS revenue
#     FROM orders o JOIN customers c ON o.customer_id = c.customer_id
#     GROUP BY c.city""")
# q4.explain()
# t4 = run("J4: BROADCAST via SQL hint", q4)

# # ---- 2.5 Other strategies (plans only) ----
# title("2.5 SHUFFLE HASH JOIN (hint) and BROADCAST NESTED LOOP JOIN (non-equal join)")
# print("--- shuffle_hash hint -> expect ShuffledHashJoin ---")
# orders.join(customers.hint("shuffle_hash"), "customer_id").explain()
# print("--- non-equal condition -> expect BroadcastNestedLoopJoin ---")
# emp.join(dept, emp.dept_id < dept.dept_id).explain()

# # ---- 2.6 Wrong-side hint ----
# title("2.6 WRONG-SIDE HINT: for a LEFT join only the RIGHT side can be broadcast")
# print("--- broadcast RIGHT side of LEFT join: works ---")
# orders.join(F.broadcast(customers), "customer_id", "left").explain()
# print("--- broadcast LEFT side of LEFT join: hint ignored (falls back) ---")
# F.broadcast(customers).join(orders, "customer_id", "left").explain()

# # ---------------------------------------------------------------------
# # SUMMARY + keep the app alive so the UI stays open
# # ---------------------------------------------------------------------
# title("SUMMARY")
# print(f"sort-merge     : {t1:6.2f} s")
# print(f"broadcast hint : {t2:6.2f} s")
# print(f"auto broadcast : {t3:6.2f} s")
# print(f"SQL hint       : {t4:6.2f} s")
print("""
WHAT TO LOOK AT NOW  (http://localhost:4040)
  SQL tab    -> open J1 and J2 side by side: J1 has Exchange+Sort on both sides,
                J2 has BroadcastExchange on the small side and none on the big side.
  Stages tab -> Shuffle Write of the orders stage: tens of MB (J1) vs a few KB (J2).
  Executors  -> a little extra Storage Memory during the broadcast.
  Environment-> search spark.sql.autoBroadcastJoinThreshold.
Holding 240 seconds... (Ctrl+C to stop early)""")
try:
    time.sleep(120)
except KeyboardInterrupt:
    pass
spark.stop()
