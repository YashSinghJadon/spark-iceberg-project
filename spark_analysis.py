"""
spark_analysis.py
=================
PySpark Analysis — Aggregations, Trends, Filtering, Joins
Run AFTER generate_data.py

Run: python spark_analysis.py
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import DoubleType
import os

# ─────────────────────────────────────────────────────────────
# SPARK SESSION — M1 Mac optimized
# ─────────────────────────────────────────────────────────────
spark = (
    SparkSession.builder
    .appName("EcommerceAnalysis")
    .master("local[*]")                          # Use all CPU cores
    .config("spark.driver.memory", "4g")         # M1 has unified memory — give Spark 4GB
    .config("spark.sql.shuffle.partitions", "8") # Low for local mode (default 200 is overkill)
    .config("spark.sql.adaptive.enabled", "true")# AQE — auto-optimizes queries
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")  # Silence noisy INFO logs

print("=" * 65)
print("  🔥 SPARK SESSION STARTED — E-Commerce Analysis")
print("=" * 65)

# ─────────────────────────────────────────────────────────────
# LOAD DATA
# ─────────────────────────────────────────────────────────────
print("\n📂 Loading CSVs...\n")

orders = (
    spark.read.csv("data/orders.csv", header=True, inferSchema=True)
    .withColumn("order_date", F.to_date("order_date"))   # string → DateType
)

products  = spark.read.csv("data/products.csv",  header=True, inferSchema=True)
customers = spark.read.csv("data/customers.csv", header=True, inferSchema=True)

print(f"  orders    → {orders.count():>10,} rows  |  {len(orders.columns)} columns")
print(f"  products  → {products.count():>10,} rows  |  {len(products.columns)} columns")
print(f"  customers → {customers.count():>10,} rows  |  {len(customers.columns)} columns")

# Cache hot tables — products & customers are small, reused in joins
products.cache()
customers.cache()

# ─────────────────────────────────────────────────────────────
# SECTION 1 — BASIC FILTERING
# ─────────────────────────────────────────────────────────────
print("\n" + "=" * 65)
print("  📌 SECTION 1: FILTERING")
print("=" * 65)

# 1a. Only DELIVERED orders
delivered = orders.filter(F.col("status") == "DELIVERED")
print(f"\n[1a] DELIVERED orders         : {delivered.count():,}")

# 1b. High-value orders (final_amount > 10,000)
high_value = orders.filter(F.col("final_amount") > 10_000)
print(f"[1b] High-value orders (>10K) : {high_value.count():,}")

# 1c. Discounted orders on weekends
weekend_discounted = orders.filter(
    (F.col("is_weekend") == True) & (F.col("discount_pct") > 0)
)
print(f"[1c] Weekend + Discounted     : {weekend_discounted.count():,}")

# 1d. UPI payments that were cancelled
upi_cancelled = orders.filter(
    (F.col("payment_method") == "UPI") & (F.col("status") == "CANCELLED")
)
print(f"[1d] UPI + Cancelled          : {upi_cancelled.count():,}")

# ─────────────────────────────────────────────────────────────
# SECTION 2 — AGGREGATIONS
# ─────────────────────────────────────────────────────────────
print("\n" + "=" * 65)
print("  📊 SECTION 2: AGGREGATIONS")
print("=" * 65)

# 2a. Revenue by date
print("\n[2a] Daily Revenue Summary:")
daily_revenue = (
    orders.groupBy("order_date")
    .agg(
        F.count("order_id").alias("total_orders"),
        F.sum("final_amount").alias("total_revenue"),
        F.avg("final_amount").alias("avg_order_value"),
        F.sum("quantity").alias("total_units_sold"),
        F.countDistinct("customer_id").alias("unique_customers"),
    )
    .orderBy("order_date")
)
daily_revenue.show(truncate=False)

# 2b. Revenue by city
print("[2b] Top 5 Cities by Revenue:")
(
    orders.groupBy("city")
    .agg(F.round(F.sum("final_amount"), 2).alias("revenue"))
    .orderBy(F.desc("revenue"))
    .limit(5)
    .show(truncate=False)
)

# 2c. Order status distribution
print("[2c] Order Status Distribution:")
(
    orders.groupBy("status")
    .agg(
        F.count("*").alias("count"),
        F.round(F.count("*") / orders.count() * 100, 2).alias("pct")
    )
    .orderBy(F.desc("count"))
    .show(truncate=False)
)

# 2d. Payment method breakdown
print("[2d] Payment Method Breakdown:")
(
    orders.groupBy("payment_method")
    .agg(
        F.count("*").alias("orders"),
        F.round(F.sum("final_amount"), 2).alias("total_revenue"),
    )
    .orderBy(F.desc("orders"))
    .show(truncate=False)
)

# ─────────────────────────────────────────────────────────────
# SECTION 3 — JOINS (Spark's most powerful feature)
# ─────────────────────────────────────────────────────────────
print("\n" + "=" * 65)
print("  🔗 SECTION 3: JOINS")
print("=" * 65)

# Build enriched dataset — orders + products + customers
enriched = (
    orders
    .join(products.select("product_id", "product_name", "category", "brand", "rating"),
          on="product_id", how="left")
    .join(customers.select("customer_id", "name", "city", "age", "gender", "is_premium"),
          on="customer_id", how="left", suffixes=("_order", "_customer"))
)

# 3a. Revenue by product category
print("\n[3a] Revenue by Product Category:")
(
    enriched.groupBy("category")
    .agg(
        F.count("order_id").alias("orders"),
        F.round(F.sum("final_amount"), 2).alias("revenue"),
        F.round(F.avg("rating"), 2).alias("avg_rating"),
    )
    .orderBy(F.desc("revenue"))
    .show(truncate=False)
)

# 3b. Premium vs Non-Premium customers
print("[3b] Premium vs Non-Premium Customer Spend:")
(
    enriched.groupBy("is_premium")
    .agg(
        F.countDistinct("customer_id").alias("unique_customers"),
        F.count("order_id").alias("total_orders"),
        F.round(F.sum("final_amount"), 2).alias("total_revenue"),
        F.round(F.avg("final_amount"), 2).alias("avg_order_value"),
    )
    .show(truncate=False)
)

# 3c. Top brands by revenue
print("[3c] Top 10 Brands by Revenue:")
(
    enriched.groupBy("brand")
    .agg(F.round(F.sum("final_amount"), 2).alias("revenue"))
    .orderBy(F.desc("revenue"))
    .limit(10)
    .show(truncate=False)
)

# 3d. Gender-wise category preference
print("[3d] Gender × Category Orders:")
(
    enriched.groupBy("gender", "category")
    .agg(F.count("order_id").alias("orders"))
    .orderBy("gender", F.desc("orders"))
    .show(30, truncate=False)
)

# ─────────────────────────────────────────────────────────────
# SECTION 4 — TRENDS (Window Functions)
# ─────────────────────────────────────────────────────────────
print("\n" + "=" * 65)
print("  📈 SECTION 4: TRENDS (Window Functions)")
print("=" * 65)

# 4a. Day-over-day revenue growth
print("\n[4a] Day-over-Day Revenue Growth %:")
daily = (
    orders.groupBy("order_date")
    .agg(F.round(F.sum("final_amount"), 2).alias("revenue"))
    .orderBy("order_date")
)

date_window = Window.orderBy("order_date")
(
    daily
    .withColumn("prev_day_revenue", F.lag("revenue", 1).over(date_window))
    .withColumn(
        "growth_pct",
        F.round(
            (F.col("revenue") - F.col("prev_day_revenue")) / F.col("prev_day_revenue") * 100,
            2
        )
    )
    .show(truncate=False)
)

# 4b. Running cumulative revenue
print("[4b] Cumulative Revenue Over Time:")
(
    daily
    .withColumn(
        "cumulative_revenue",
        F.round(F.sum("revenue").over(date_window.rowsBetween(Window.unboundedPreceding, 0)), 2)
    )
    .show(truncate=False)
)

# 4c. Top customer per city by spend (RANK window)
print("[4c] Top Spending Customer per City:")
city_window = Window.partitionBy("city_order").orderBy(F.desc("total_spend"))
(
    enriched.groupBy("city_order", "customer_id", "name")
    .agg(F.round(F.sum("final_amount"), 2).alias("total_spend"))
    .withColumn("rank", F.rank().over(city_window))
    .filter(F.col("rank") == 1)
    .orderBy("city_order")
    .select("city_order", "customer_id", "name", "total_spend")
    .show(15, truncate=False)
)

# 4d. 3-day rolling average order value (by date)
print("[4d] Rolling Avg Order Value (3-day window):")
rolling_window = Window.orderBy("order_date").rowsBetween(-2, 0)
(
    daily_revenue
    .withColumn(
        "rolling_3d_avg_order_value",
        F.round(F.avg("avg_order_value").over(rolling_window), 2)
    )
    .select("order_date", "avg_order_value", "rolling_3d_avg_order_value")
    .show(truncate=False)
)

# ─────────────────────────────────────────────────────────────
# DONE
# ─────────────────────────────────────────────────────────────
print("\n" + "=" * 65)
print("  ✅ ALL ANALYSIS COMPLETE!")
print("=" * 65)
print("\n▶️  Next step: python iceberg_loader.py")

spark.stop()
