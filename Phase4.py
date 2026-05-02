#!/usr/bin/env python
# coding: utf-8

# ## Phase4_RealTime_Analytics (COMPLETE)
# Spark Structured Streaming with checkpoint, spike detection,
# and Fabric real-time analytics output

# ─────────────────────────────────────────────
# CELL 1 – Schema definition
# ─────────────────────────────────────────────
from pyspark.sql.types import StructType, IntegerType, StringType, DoubleType, TimestampType
from pyspark.sql.functions import col, sum as spark_sum, window, current_timestamp
import time

schema = (
    StructType()
    .add("transaction_id", IntegerType())
    .add("customer_id",    IntegerType())
    .add("product_id",     StringType())
    .add("store_id",       StringType())
    .add("quantity",       IntegerType())
    .add("price",          DoubleType())
    .add("timestamp",      StringType())
)

# ─────────────────────────────────────────────
# CELL 2 – Read streaming data from Lakehouse Files folder
# ─────────────────────────────────────────────
stream_df = (
    spark.readStream
    .schema(schema)
    .option("maxFilesPerTrigger", 1)   # process one file at a time (simulates real-time)
    .csv("Files/")
)

# ─────────────────────────────────────────────
# CELL 3 – Compute total_amount per record
# ─────────────────────────────────────────────
processed_stream = stream_df.withColumn(
    "total_amount",
    col("quantity") * col("price")
)

# ─────────────────────────────────────────────
# CELL 4 – Aggregate: total sales per product
# ─────────────────────────────────────────────
agg_stream = (
    processed_stream
    .groupBy("product_id")
    .agg(spark_sum("total_amount").alias("total_sales"))
)

# ─────────────────────────────────────────────
# CELL 5 – Spike detection: flag products with sudden high demand
# ─────────────────────────────────────────────
SPIKE_THRESHOLD = 3000

spike_df = agg_stream.filter(col("total_sales") > SPIKE_THRESHOLD)

# ─────────────────────────────────────────────
# CELL 6 – Write stream to console WITH checkpoint
# Checkpoint is mandatory for fault tolerance & exactly-once delivery
# ─────────────────────────────────────────────
query_console = (
    spike_df.writeStream
    .outputMode("complete")
    .format("console")
    .option("checkpointLocation", "Files/checkpoints/spike_detection/")  # ✅ ADDED
    .trigger(processingTime="5 seconds")
    .start()
)

time.sleep(10)
query_console.stop()
print("✅ Console stream stopped.")

# ─────────────────────────────────────────────
# CELL 7 – Write stream to Fabric Lakehouse Delta table
# This is the correct approach for Fabric real-time analytics
# Replace console with a Delta table sink
# ─────────────────────────────────────────────
query_delta = (
    processed_stream
    .groupBy("product_id")
    .agg(spark_sum("total_amount").alias("total_sales"))
    .filter(col("total_sales") > SPIKE_THRESHOLD)
    .writeStream
    .outputMode("complete")
    .format("delta")                                              # ✅ Delta table sink
    .option("checkpointLocation", "Files/checkpoints/delta_spike/")  # ✅ Checkpoint
    .option("path", "Tables/realtime_spike_alerts")               # ✅ Lakehouse table path
    .trigger(processingTime="5 seconds")
    .start()
)

time.sleep(10)
query_delta.stop()
print("✅ Delta stream stopped. Results written to realtime_spike_alerts table.")

# ─────────────────────────────────────────────
# CELL 8 – Verify: read back the delta sink table
# ─────────────────────────────────────────────
try:
    result = spark.read.format("delta").load("Tables/realtime_spike_alerts")
    print(f"\n📊 Spike alerts captured: {result.count()} products above threshold")
    result.orderBy(col("total_sales").desc()).show()
except Exception as e:
    print(f"Note: Table may be empty if no spikes found — {e}")

# ─────────────────────────────────────────────
# CELL 9 – Windowed streaming (time-based aggregation)
# Use case: detect spikes in a rolling 5-minute window
# ─────────────────────────────────────────────
from pyspark.sql.functions import to_timestamp

windowed_stream_df = (
    spark.readStream
    .schema(schema)
    .option("maxFilesPerTrigger", 1)
    .csv("Files/")
    .withColumn("event_time", to_timestamp(col("timestamp")))
    .withColumn("total_amount", col("quantity") * col("price"))
)

windowed_agg = (
    windowed_stream_df
    .groupBy(
        window(col("event_time"), "5 minutes"),   # 5-min tumbling window
        col("product_id")
    )
    .agg(spark_sum("total_amount").alias("window_sales"))
)

query_window = (
    windowed_agg.writeStream
    .outputMode("complete")
    .format("console")
    .option("checkpointLocation", "Files/checkpoints/windowed/")   # ✅ Checkpoint
    .option("truncate", "false")
    .start()
)

time.sleep(10)
query_window.stop()
print("✅ Windowed streaming query stopped.")
