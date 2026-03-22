"""
iceberg_loader.py
=================
Loads orders data into Apache Iceberg with best practices:
  - Date partitioning
  - Schema evolution demo
  - ACID writes (append per date → simulates 5 batch loads)
  - Snapshot inspection for time travel

Run AFTER spark_analysis.py
Run: python iceberg_loader.py
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import os, shutil

# ─────────────────────────────────────────────────────────────
# ICEBERG + SPARK CONFIG (M1 Mac, local mode)
# ─────────────────────────────────────────────────────────────
WAREHOUSE_PATH = os.path.abspath("warehouse")    # Local Iceberg warehouse
CATALOG        = "local"
DB             = "ecommerce"
TABLE          = "orders"
FULL_TABLE     = f"{CATALOG}.{DB}.{TABLE}"

# Clean previous warehouse so we start fresh
if os.path.exists(WAREHOUSE_PATH):
    shutil.rmtree(WAREHOUSE_PATH)
    print("🧹 Old warehouse cleaned.")

spark = (
    SparkSession.builder
    .appName("IcebergLoader")
    .master("local[*]")

    # ── Iceberg runtime JAR (pulled from Maven via --packages, see run cmd) ──
    .config("spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")

    # ── Use in-process Hadoop catalog (no Hive/Metastore needed) ──
    .config(f"spark.sql.catalog.{CATALOG}",
            "org.apache.iceberg.spark.SparkCatalog")
    .config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
    .config(f"spark.sql.catalog.{CATALOG}.warehouse", WAREHOUSE_PATH)

    # ── Performance ──
    .config("spark.driver.memory", "4g")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

print("=" * 65)
print("  🧊 ICEBERG LOADER STARTED")
print(f"  Warehouse: {WAREHOUSE_PATH}")
print("=" * 65)

# ─────────────────────────────────────────────────────────────
# LOAD SOURCE CSV
# ─────────────────────────────────────────────────────────────
print("\n📂 Reading orders CSV...")
orders_raw = (
    spark.read.csv("data/orders.csv", header=True, inferSchema=True)
    .withColumn("order_date", F.to_date("order_date"))
)
DATES = [r["order_date"] for r in
         orders_raw.select("order_date").distinct().orderBy("order_date").collect()]
print(f"   Found {len(DATES)} dates: {[str(d) for d in DATES]}")

# ─────────────────────────────────────────────────────────────
# BEST PRACTICE 1 — CREATE TABLE WITH EXPLICIT DDL
# Partition by order_date for:
#   • Fast date-range queries (partition pruning)
#   • Time travel per day
#   • Incremental batch loads
# ─────────────────────────────────────────────────────────────
print("\n🏗️  Creating Iceberg table with partitioning...")

spark.sql(f"CREATE DATABASE IF NOT EXISTS {CATALOG}.{DB}")

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {FULL_TABLE} (
        order_id        STRING,
        order_date      DATE,
        customer_id     STRING,
        product_id      STRING,
        quantity        INT,
        unit_price      DOUBLE,
        discount_pct    DOUBLE,
        final_amount    DOUBLE,
        status          STRING,
        payment_method  STRING,
        delivery_days   INT,
        city            STRING,
        is_weekend      BOOLEAN
    )
    USING iceberg
    PARTITIONED BY (order_date)
    TBLPROPERTIES (
        'write.format.default'          = 'parquet',
        'write.parquet.compression-codec' = 'snappy',
        'write.metadata.delete-after-commit.enabled' = 'true',
        'write.metadata.previous-versions-max'       = '10',
        'history.expire.max-snapshot-age-ms'         = '604800000'
    )
""")
print(f"   ✅ Table {FULL_TABLE} created.")

# ─────────────────────────────────────────────────────────────
# BEST PRACTICE 2 — LOAD ONE PARTITION PER BATCH
# In production: each date = one daily ETL job
# Here: we simulate 5 days of ingestion one by one
# Each write creates a NEW SNAPSHOT → enables time travel!
# ─────────────────────────────────────────────────────────────
print("\n📥 Loading data date by date (simulating 5 ETL batches)...\n")

for date in DATES:
    date_str = str(date)
    partition_df = orders_raw.filter(F.col("order_date") == date)
    row_count    = partition_df.count()

    (
        partition_df.writeTo(FULL_TABLE)
        .option("fanout-enabled", "true")   # Best practice: allow out-of-order writes
        .append()
    )
    print(f"   ✅ Loaded {date_str}  →  {row_count:,} rows  (new snapshot created)")

# ─────────────────────────────────────────────────────────────
# BEST PRACTICE 3 — VERIFY TABLE
# ─────────────────────────────────────────────────────────────
print("\n\n" + "=" * 65)
print("  🔍 TABLE VERIFICATION")
print("=" * 65)

total = spark.table(FULL_TABLE).count()
print(f"\n  Total rows in Iceberg table: {total:,}")

print("\n  Row count per partition (order_date):")
spark.sql(f"""
    SELECT order_date, COUNT(*) as row_count
    FROM {FULL_TABLE}
    GROUP BY order_date
    ORDER BY order_date
""").show(truncate=False)

# ─────────────────────────────────────────────────────────────
# BEST PRACTICE 4 — INSPECT SNAPSHOTS (Time Travel foundation)
# ─────────────────────────────────────────────────────────────
print("=" * 65)
print("  📸 SNAPSHOT HISTORY (Iceberg's superpower!)")
print("=" * 65)

snapshots = spark.sql(f"SELECT snapshot_id, committed_at, operation, summary FROM {FULL_TABLE}.snapshots")
snapshots.show(truncate=False)

# Collect snapshot IDs for time travel
snapshot_rows = snapshots.orderBy("committed_at").collect()
snapshot_ids  = [r["snapshot_id"] for r in snapshot_rows]
print(f"  Total snapshots : {len(snapshot_ids)}")

# ─────────────────────────────────────────────────────────────
# BEST PRACTICE 5 — TIME TRAVEL QUERIES
# ─────────────────────────────────────────────────────────────
print("\n" + "=" * 65)
print("  ⏳ TIME TRAVEL QUERIES")
print("=" * 65)

# Time travel by snapshot ID
for i, snap_id in enumerate(snapshot_ids):
    count = spark.read.option("snapshot-id", snap_id).table(FULL_TABLE).count()
    print(f"  Snapshot #{i+1}  (id={snap_id})  →  {count:,} rows")

# ─────────────────────────────────────────────────────────────
# BEST PRACTICE 6 — SCHEMA EVOLUTION (Add new column safely)
# In Iceberg: ADD COLUMN never rewrites data — just updates metadata!
# ─────────────────────────────────────────────────────────────
print("\n" + "=" * 65)
print("  🔄 SCHEMA EVOLUTION — Adding 'revenue_tier' column")
print("=" * 65)

spark.sql(f"ALTER TABLE {FULL_TABLE} ADD COLUMN revenue_tier STRING")

# Backfill the new column using UPDATE (Iceberg ACID update)
spark.sql(f"""
    UPDATE {FULL_TABLE}
    SET revenue_tier = CASE
        WHEN final_amount < 500    THEN 'LOW'
        WHEN final_amount < 5000   THEN 'MEDIUM'
        WHEN final_amount < 20000  THEN 'HIGH'
        ELSE                            'PREMIUM'
    END
""")

print("\n  Revenue tier distribution after schema evolution:")
spark.sql(f"""
    SELECT revenue_tier, COUNT(*) as orders,
           ROUND(SUM(final_amount), 2) as revenue
    FROM {FULL_TABLE}
    GROUP BY revenue_tier
    ORDER BY revenue DESC
""").show(truncate=False)

# ─────────────────────────────────────────────────────────────
# BEST PRACTICE 7 — INSPECT TABLE FILES & METADATA
# ─────────────────────────────────────────────────────────────
print("=" * 65)
print("  📁 TABLE FILES METADATA")
print("=" * 65)
spark.sql(f"SELECT file_path, record_count, file_size_in_bytes FROM {FULL_TABLE}.files LIMIT 5").show(truncate=False)

print("\n" + "=" * 65)
print("  ✅ ICEBERG LOAD COMPLETE!")
print("=" * 65)
print("\n▶️  Next step: python time_travel.py")

spark.stop()
