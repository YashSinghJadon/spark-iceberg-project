"""
generate_data.py
================
Generates 1,000,000 e-commerce order records across 5 dates (200,000 per date).
Output: data/orders.csv, data/products.csv, data/customers.csv

Run: python generate_data.py
"""

import csv
import random
import os
from datetime import datetime, timedelta
from faker import Faker

fake = Faker("en_IN")  # Indian locale for realistic names/cities
random.seed(42)
Faker.seed(42)

# ─────────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────────
OUTPUT_DIR       = "data"
ORDERS_FILE      = os.path.join(OUTPUT_DIR, "orders.csv")
PRODUCTS_FILE    = os.path.join(OUTPUT_DIR, "products.csv")
CUSTOMERS_FILE   = os.path.join(OUTPUT_DIR, "customers.csv")

DATES            = ["2024-01-01", "2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05"]
ROWS_PER_DATE    = 200_000
TOTAL_ROWS       = len(DATES) * ROWS_PER_DATE   # 1,000,000

NUM_PRODUCTS     = 500
NUM_CUSTOMERS    = 50_000

CATEGORIES       = ["Electronics", "Clothing", "Books", "Home & Kitchen", "Sports", "Beauty", "Toys", "Grocery"]
STATUSES         = ["DELIVERED", "SHIPPED", "PENDING", "CANCELLED", "RETURNED"]
STATUS_WEIGHTS   = [0.55, 0.20, 0.10, 0.10, 0.05]
PAYMENT_METHODS  = ["UPI", "Credit Card", "Debit Card", "Net Banking", "COD", "Wallet"]
CITIES           = [
    "Mumbai", "Delhi", "Bangalore", "Hyderabad", "Chennai",
    "Kolkata", "Pune", "Ahmedabad", "Jaipur", "Lucknow",
    "Surat", "Nagpur", "Indore", "Bhopal", "Patna"
]

os.makedirs(OUTPUT_DIR, exist_ok=True)

# ─────────────────────────────────────────────
# STEP 1: Generate Products (lookup table)
# ─────────────────────────────────────────────
print("📦 Generating products...")
products = []
for i in range(1, NUM_PRODUCTS + 1):
    category = random.choice(CATEGORIES)
    base_price = round(random.uniform(50, 50000), 2)
    products.append({
        "product_id":   f"PROD{i:04d}",
        "product_name": fake.catch_phrase()[:50],
        "category":     category,
        "brand":        fake.company()[:30],
        "base_price":   base_price,
        "rating":       round(random.uniform(1.0, 5.0), 1),
        "stock":        random.randint(0, 5000),
    })

with open(PRODUCTS_FILE, "w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(f, fieldnames=products[0].keys())
    writer.writeheader()
    writer.writerows(products)
print(f"   ✅ {NUM_PRODUCTS} products written → {PRODUCTS_FILE}")

# ─────────────────────────────────────────────
# STEP 2: Generate Customers (lookup table)
# ─────────────────────────────────────────────
print("👤 Generating customers...")
customers = []
for i in range(1, NUM_CUSTOMERS + 1):
    customers.append({
        "customer_id":  f"CUST{i:06d}",
        "name":         fake.name(),
        "email":        fake.email(),
        "city":         random.choice(CITIES),
        "state":        fake.state(),
        "age":          random.randint(18, 70),
        "gender":       random.choice(["M", "F", "Other"]),
        "is_premium":   random.choice([True, False]),
        "joined_date":  fake.date_between(start_date="-5y", end_date="-1y").isoformat(),
    })

with open(CUSTOMERS_FILE, "w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(f, fieldnames=customers[0].keys())
    writer.writeheader()
    writer.writerows(customers)
print(f"   ✅ {NUM_CUSTOMERS} customers written → {CUSTOMERS_FILE}")

# ─────────────────────────────────────────────
# STEP 3: Generate Orders (1M rows, 200K per date)
# ─────────────────────────────────────────────
print(f"\n🛒 Generating {TOTAL_ROWS:,} orders across {len(DATES)} dates...")
print("   (This may take ~30-60 seconds...)\n")

product_ids   = [p["product_id"]  for p in products]
product_price = {p["product_id"]: p["base_price"] for p in products}
customer_ids  = [c["customer_id"] for c in customers]

order_fields = [
    "order_id", "order_date", "customer_id", "product_id",
    "quantity", "unit_price", "discount_pct", "final_amount",
    "status", "payment_method", "delivery_days", "city", "is_weekend"
]

order_counter = 1

with open(ORDERS_FILE, "w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(f, fieldnames=order_fields)
    writer.writeheader()

    for date_str in DATES:
        date_obj   = datetime.strptime(date_str, "%Y-%m-%d")
        is_weekend = date_obj.weekday() >= 5  # Sat/Sun

        batch = []
        for _ in range(ROWS_PER_DATE):
            pid          = random.choice(product_ids)
            base_price   = product_price[pid]
            quantity     = random.randint(1, 10)
            discount_pct = round(random.choice([0, 5, 10, 15, 20, 25, 30]), 1)
            unit_price   = round(base_price * random.uniform(0.8, 1.2), 2)
            final_amount = round(unit_price * quantity * (1 - discount_pct / 100), 2)
            status       = random.choices(STATUSES, weights=STATUS_WEIGHTS, k=1)[0]
            delivery_days = random.randint(1, 14) if status != "CANCELLED" else 0

            batch.append({
                "order_id":       f"ORD{order_counter:08d}",
                "order_date":     date_str,
                "customer_id":    random.choice(customer_ids),
                "product_id":     pid,
                "quantity":       quantity,
                "unit_price":     unit_price,
                "discount_pct":   discount_pct,
                "final_amount":   final_amount,
                "status":         status,
                "payment_method": random.choice(PAYMENT_METHODS),
                "delivery_days":  delivery_days,
                "city":           random.choice(CITIES),
                "is_weekend":     is_weekend,
            })
            order_counter += 1

        writer.writerows(batch)
        print(f"   ✅ {date_str} — {ROWS_PER_DATE:,} orders written (Total so far: {order_counter-1:,})")

print(f"\n🎉 DONE! {TOTAL_ROWS:,} orders written → {ORDERS_FILE}")
print(f"\n📁 Files generated:")
print(f"   • {ORDERS_FILE}   (~{TOTAL_ROWS//1000}K rows)")
print(f"   • {PRODUCTS_FILE} ({NUM_PRODUCTS} rows)")
print(f"   • {CUSTOMERS_FILE} ({NUM_CUSTOMERS} rows)")
print(f"\n▶️  Next step: python spark_analysis.py")
