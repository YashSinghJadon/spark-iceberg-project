# 🔥 Spark + Iceberg — 1 Million Record Data Engineering Project

A hands-on data engineering project demonstrating **Apache Spark** and **Apache Iceberg** on a 1 million record e-commerce dataset. Covers aggregations, trends, filtering, joins, partitioning, schema evolution, and time travel.

---

## 📁 Project Structure

```
spark-iceberg-project/
├── generate_data.py      # Generates 1M records (5 dates × 200K rows)
├── spark_analysis.py     # PySpark: filtering, aggregations, joins, window functions
├── iceberg_loader.py     # Loads data to Iceberg with best practices
├── time_travel.py        # Iceberg time travel & rollback demo
├── requirements.txt
└── data/                 # Generated CSVs (gitignored)
    ├── orders.csv        # 1,000,000 rows — Fact table
    ├── products.csv      # 500 rows      — Dimension table
    └── customers.csv     # 50,000 rows   — Dimension table
```

---

## 🛠️ Setup (macOS M1/M2)

### Prerequisites
```bash
# Java 11 (required for Spark)
brew install openjdk@11
echo 'export PATH="/opt/homebrew/opt/openjdk@11/bin:$PATH"' >> ~/.zshrc
echo 'export JAVA_HOME="/opt/homebrew/opt/openjdk@11"' >> ~/.zshrc
source ~/.zshrc
java -version  # should show openjdk 11.x.x

# Python virtual environment
python3 -m venv spark-iceberg-env
source spark-iceberg-env/bin/activate
pip install -r requirements.txt
```

---

## ▶️ Run Order

### Step 1 — Generate Data
```bash
python generate_data.py
```
Generates `data/orders.csv` (1M rows), `data/products.csv`, `data/customers.csv`

---

### Step 2 — PySpark Analysis
```bash
python spark_analysis.py
```
**What it demonstrates:**
- **Filtering** — delivered orders, high-value orders, weekend discounts
- **Aggregations** — daily revenue, city-wise revenue, status distribution
- **Joins** — orders ⟕ products ⟕ customers (Star Schema)
- **Window Functions** — DoD growth, cumulative revenue, rolling averages, RANK

---

### Step 3 — Load to Iceberg
```bash
# Iceberg JAR must be passed at submit time:
spark-submit \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.0 \
  iceberg_loader.py
```
**What it demonstrates:**
- Explicit DDL table creation with partition spec
- Date-partitioned incremental batch loads (5 batches = 5 snapshots)
- Schema evolution (`ALTER TABLE ADD COLUMN`)
- ACID `UPDATE` on Iceberg table
- Snapshot & file metadata inspection

---

### Step 4 — Time Travel
```bash
spark-submit \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.0 \
  time_travel.py
```
**What it demonstrates:**
- Query any past snapshot by `snapshot_id`
- Row count growth across 5 snapshots
- Revenue comparison: snapshot #2 vs current
- Status distribution evolution
- **Rollback** to any past state (metadata-only, instant!)
- Restore to latest

---

## 🧊 Iceberg Best Practices Used

| Practice | Detail |
|---|---|
| Explicit DDL | Schema defined upfront, not inferred |
| Partition by date | Enables partition pruning on date filters |
| Snappy compression | Smaller files, faster reads |
| Incremental appends | One batch per date = clean snapshot history |
| fanout-enabled | Handles out-of-order writes safely |
| Schema Evolution | `ADD COLUMN` without data rewrite |
| Metadata expiry config | Prevents unbounded metadata growth |
| Time Travel | Query/rollback to any historical snapshot |

---

## 📊 Dataset Schema

### orders.csv (Fact Table — 1M rows)
| Column | Type | Description |
|---|---|---|
| order_id | STRING | Unique order ID |
| order_date | DATE | One of 5 dates (partitioned on this) |
| customer_id | STRING | FK → customers |
| product_id | STRING | FK → products |
| quantity | INT | Units ordered |
| unit_price | DOUBLE | Price per unit |
| discount_pct | DOUBLE | Discount applied |
| final_amount | DOUBLE | Revenue recognized |
| status | STRING | DELIVERED/SHIPPED/PENDING/CANCELLED/RETURNED |
| payment_method | STRING | UPI/Credit Card/COD/etc. |
| delivery_days | INT | Days to deliver |
| city | STRING | Indian city |
| is_weekend | BOOLEAN | Weekend order flag |

---

## 🧠 Key Concepts Learned
- **Star Schema** — Fact + Dimension table design
- **Partition Pruning** — Iceberg skips irrelevant partitions automatically
- **Snapshots** — Every write = immutable snapshot (append-only log)
- **Time Travel** — Query historical state without storing duplicate data
- **Schema Evolution** — Add/rename columns without breaking readers
- **ACID Writes** — Iceberg guarantees consistency even on partial failures

---

## 📦 Tech Stack
- **Apache Spark 3.5.1** — Distributed data processing
- **Apache Iceberg 1.5.0** — Open table format
- **PySpark** — Python API for Spark
- **Parquet + Snappy** — Columnar storage format
- **Python 3.11+** — Runtime

---

*Built on macOS M1 | Java 11 | Local Spark mode*
