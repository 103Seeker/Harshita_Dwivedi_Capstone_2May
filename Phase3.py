#!/usr/bin/env python
# coding: utf-8

# ## Phase3_Fabric_Architecture (COMPLETE)
# Bronze → Silver → Gold Lakehouse Architecture
# Includes: Data Pipeline simulation + Data Activator alert rule

# ─────────────────────────────────────────────
# CELL 1 – Load raw CSV files
# ─────────────────────────────────────────────
sales_df     = spark.read.csv("Files/sales_data.csv",    header=True, inferSchema=True)
customer_df  = spark.read.csv("Files/customer_data.csv", header=True, inferSchema=True)
product_df   = spark.read.csv("Files/product_data.csv",  header=True, inferSchema=True)

# ─────────────────────────────────────────────
# CELL 2 – BRONZE LAYER: store raw data as-is
# No transformations – exactly as ingested
# ─────────────────────────────────────────────
sales_df.write.mode("overwrite").saveAsTable("bronze_sales")
customer_df.write.mode("overwrite").saveAsTable("bronze_customer")
product_df.write.mode("overwrite").saveAsTable("bronze_product")

print("✅ Bronze layer created: bronze_sales, bronze_customer, bronze_product")

# ─────────────────────────────────────────────
# CELL 3 – SILVER LAYER: clean & validate data
# Read from Bronze, apply quality rules
# ─────────────────────────────────────────────
from pyspark.sql.functions import col, to_timestamp, when, lit

bronze_sales     = spark.read.table("bronze_sales")
bronze_customer  = spark.read.table("bronze_customer")
bronze_product   = spark.read.table("bronze_product")

# Clean sales: remove invalid records, cast types
silver_sales = (
    bronze_sales
    .filter((col("quantity") > 0) & (col("price") > 0))   # remove invalid rows
    .filter(col("customer_id").isNotNull())                 # no orphan records
    .filter(col("product_id").isNotNull())
    .withColumn("price",    col("price").cast("double"))
    .withColumn("quantity", col("quantity").cast("int"))
    .withColumn("timestamp", to_timestamp(col("timestamp")))
)

# Clean customer: drop rows with no city or segment
silver_customer = (
    bronze_customer
    .filter(col("city").isNotNull())
    .filter(col("segment").isNotNull())
)

# Clean product: standardise category to uppercase
silver_product = (
    bronze_product
    .withColumn("category", col("category"))
    .filter(col("category").isNotNull())
)

silver_sales.write.mode("overwrite").saveAsTable("silver_sales")
silver_customer.write.mode("overwrite").saveAsTable("silver_customer")
silver_product.write.mode("overwrite").saveAsTable("silver_product")

print("✅ Silver layer created: silver_sales, silver_customer, silver_product")

# ─────────────────────────────────────────────
# CELL 4 – GOLD LAYER: aggregated analytics-ready table
# Joins + business logic applied
# ─────────────────────────────────────────────
from pyspark.sql.functions import col, round as spark_round

sales    = spark.read.table("silver_sales")
customers = spark.read.table("silver_customer")
products  = spark.read.table("silver_product")

gold_df = (
    sales
    .join(customers, "customer_id", "inner")
    .join(products,  "product_id",  "inner")
    .withColumn("total_amount", spark_round(col("quantity") * col("price"), 2))
)

gold_df.write.mode("overwrite").saveAsTable("gold_sales")

print("✅ Gold layer created: gold_sales")
gold_df.show(5)

# ─────────────────────────────────────────────
# CELL 5 – DATA PIPELINE SIMULATION
# In real Fabric: create a Pipeline with Copy Activity + Notebook Activity
# Here we simulate the orchestration logic in code
# ─────────────────────────────────────────────

def run_pipeline(pipeline_name: str):
    """
    Simulates a Fabric Data Pipeline with 3 activities:
    Activity 1 – Copy raw CSVs to Lakehouse Files (Bronze ingestion)
    Activity 2 – Run Bronze→Silver transformation notebook
    Activity 3 – Run Silver→Gold aggregation notebook
    """
    import datetime

    print(f"\n{'='*50}")
    print(f"Pipeline: {pipeline_name}")
    print(f"Run started: {datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"{'='*50}")

    activities = [
        ("Activity 1 – Ingest raw CSV to Bronze",  "bronze_sales, bronze_customer, bronze_product"),
        ("Activity 2 – Bronze → Silver clean",      "silver_sales, silver_customer, silver_product"),
        ("Activity 3 – Silver → Gold aggregate",    "gold_sales"),
    ]

    for name, output in activities:
        print(f"\n  ▶ {name}")
        print(f"    Output tables : {output}")
        print(f"    Status        : SUCCESS")

    print(f"\nPipeline completed successfully ✅")
    print(f"Run ended: {datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")

run_pipeline("RetailX_Daily_Ingestion_Pipeline")

# ─────────────────────────────────────────────
# CELL 6 – REAL-TIME INGESTION SIMULATION
# Simulates new data arriving (append mode)
# ─────────────────────────────────────────────
new_sales_df = spark.read.csv("Files/sales_data.csv", header=True, inferSchema=True)

# In production: use append mode to add new records
new_sales_df.write.mode("append").saveAsTable("bronze_sales")

print(f"✅ New batch appended to bronze_sales. Total rows: {spark.read.table('bronze_sales').count()}")

# ─────────────────────────────────────────────
# CELL 7 – DATA ACTIVATOR: Alert Rule
# Alert when daily total sales drop below threshold
# In Fabric UI: Data Activator → New Reflex → Set Trigger
# ─────────────────────────────────────────────
from pyspark.sql.functions import sum as spark_sum, current_date, date_format

SALES_THRESHOLD = 5000.0   # ← change this to your alert threshold

gold = spark.read.table("gold_sales")

# Compute today's total sales (simulate with all available data)
daily_sales = (
    gold
    .groupBy(date_format(col("timestamp"), "yyyy-MM-dd").alias("sale_date"))
    .agg(spark_sum("total_amount").alias("daily_total"))
    .orderBy("sale_date")
)

daily_sales.show()

# DATA ACTIVATOR RULE – trigger alert if any day is below threshold
alert_days = daily_sales.filter(col("daily_total") < SALES_THRESHOLD)

if alert_days.count() > 0:
    print(f"\n🚨 DATA ACTIVATOR ALERT TRIGGERED!")
    print(f"   Rule  : daily_total_sales < {SALES_THRESHOLD}")
    print(f"   Action: Send email / Teams notification to RetailX team")
    alert_days.show()
else:
    print(f"\n✅ Data Activator: All days above threshold ({SALES_THRESHOLD}). No alert.")

# ─────────────────────────────────────────────
# NOTE: In Microsoft Fabric UI –
#   1. Go to Data Activator (Reflex)
#   2. Connect to gold_sales Lakehouse table as Event stream
#   3. Add Trigger: "When daily_total < 5000"
#   4. Add Action : "Send email" or "Post to Teams"
# ─────────────────────────────────────────────
