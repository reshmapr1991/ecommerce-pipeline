import os
os.environ["HADOOP_HOME"] = r"C:\Users\Public\PycharmProjects\hadoop"
os.environ["PATH"] = r"C:\Users\Public\PycharmProjects\hadoop\bin;" + os.environ.get("PATH", "")

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, sum, count, avg, round,
    when, month, year, to_timestamp, desc
)

spark = SparkSession.builder \
    .appName("Olist ETL Pipeline") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# ── READ FROM CSV FILES DIRECTLY ──────────────────────────────────────────────
DATA_DIR = r"C:\Users\Public\PycharmProjects\ecommerce_pipeline\data\raw"
OUTPUT_DIR = r"C:\Users\Public\PycharmProjects\ecommerce_pipeline\data\processed"

os.makedirs(OUTPUT_DIR, exist_ok=True)

print("="*50)
print("OLIST SPARK TRANSFORMATION")
print("="*50)

# read CSV files
print("Reading CSV files...")
orders   = spark.read.csv(f"{DATA_DIR}/olist_orders_dataset.csv",
                          header=True, inferSchema=True)
items    = spark.read.csv(f"{DATA_DIR}/olist_order_items_dataset.csv",
                          header=True, inferSchema=True)
customers= spark.read.csv(f"{DATA_DIR}/olist_customers_dataset.csv",
                          header=True, inferSchema=True)
products = spark.read.csv(f"{DATA_DIR}/olist_products_dataset.csv",
                          header=True, inferSchema=True)
payments = spark.read.csv(f"{DATA_DIR}/olist_order_payments_dataset.csv",
                          header=True, inferSchema=True)

print(f"Orders   : {orders.count():,}")
print(f"Items    : {items.count():,}")
print(f"Customers: {customers.count():,}")
print(f"Products : {products.count():,}")
print(f"Payments : {payments.count():,}")

# ── TRANSFORMATION 1: Revenue by category ────────────────────────────────────
print("\n--- Top 10 Revenue by Product Category ---")
revenue_by_category = items \
    .join(products, on="product_id", how="left") \
    .groupBy("product_category_name") \
    .agg(
        round(sum("price"), 2).alias("total_revenue"),
        count("order_id").alias("total_orders"),
        round(avg("price"), 2).alias("avg_price")
    ) \
    .orderBy(desc("total_revenue")) \
    .limit(10)

revenue_by_category.show(truncate=False)

# ── TRANSFORMATION 2: Monthly revenue trend ───────────────────────────────────
print("\n--- Monthly Revenue Trend ---")
orders_with_date = orders \
    .withColumn("order_purchase_timestamp",
                to_timestamp(col("order_purchase_timestamp"))) \
    .withColumn("year",  year(col("order_purchase_timestamp"))) \
    .withColumn("month", month(col("order_purchase_timestamp")))

monthly_revenue = orders_with_date \
    .join(payments, on="order_id", how="left") \
    .groupBy("year", "month") \
    .agg(
        round(sum("payment_value"), 2).alias("monthly_revenue"),
        count("order_id").alias("order_count")
    ) \
    .orderBy("year", "month")

monthly_revenue.show(20)

# ── TRANSFORMATION 3: Revenue by customer state ───────────────────────────────
print("\n--- Top 10 Revenue by Customer State ---")
state_analysis = orders \
    .join(customers, on="customer_id", how="left") \
    .join(payments, on="order_id", how="left") \
    .groupBy("customer_state") \
    .agg(
        count("order_id").alias("total_orders"),
        round(sum("payment_value"), 2).alias("total_revenue"),
        round(avg("payment_value"), 2).alias("avg_order_value")
    ) \
    .orderBy(desc("total_revenue")) \
    .limit(10)

state_analysis.show()

# ── SAVE RESULTS AS CSV ───────────────────────────────────────────────────────
print("\nSaving results...")
revenue_by_category.toPandas().to_csv(
    f"{OUTPUT_DIR}/revenue_by_category.csv", index=False)
monthly_revenue.toPandas().to_csv(
    f"{OUTPUT_DIR}/monthly_revenue.csv", index=False)
state_analysis.toPandas().to_csv(
    f"{OUTPUT_DIR}/state_analysis.csv", index=False)

print("✅ Saved revenue_by_category.csv")
print("✅ Saved monthly_revenue.csv")
print("✅ Saved state_analysis.csv")

spark.stop()
print("\nSpark transformation complete!")