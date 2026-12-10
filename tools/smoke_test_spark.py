"""Smoke test: verify that a local Spark session starts and can run a job.

The job is deliberately tiny: it proves that the JVM, the Python worker and the
shuffle machinery work together, without touching the dataset.

Run:
    spark-submit --master local[2] tools/smoke_test_spark.py
"""
import sys

from pyspark.sql import functions as F
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("nids-smoke-test")
    .master("local[2]")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

print("SPARK_VERSION=" + spark.version)
print("PYTHON_VERSION=" + sys.version.split()[0])
print("PYSPARK_PYTHON=" + str(spark.conf.get("spark.pyspark.python", "unset")))

df = (
    spark.range(0, 10000)
    .withColumn("bucket", F.col("id") % 7)
    .groupBy("bucket")
    .count()
    .orderBy("bucket")
)
rows = df.collect()
print("ROWS=", len(rows))
print("SUM=", sum(row["count"] for row in rows))
assert len(rows) == 7 and sum(row["count"] for row in rows) == 10000

spark.stop()
print("SMOKE_TEST=OK")
