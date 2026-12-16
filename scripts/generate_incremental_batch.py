
import csv
import json
import random
import shutil

from pathlib import Path
from datetime import datetime, timedelta

import boto3

random.seed(43)

BASE = Path(__file__).resolve().parents[1]

RAW = BASE / "data" / "raw"

BACKUP = BASE / "data" / "batch_001_backup"

BUCKET = "khush-retail-spark-datalake"

REGION = "us-east-1"

BATCH_ID = "batch_002"

s3 = boto3.client("s3", region_name=REGION)

RAW.mkdir(parents=True, exist_ok=True)

# Preserve original local batch

if not BACKUP.exists():

    with open(RAW / "generation_manifest.json") as f:
        previous = json.load(f)

    assert previous["batch_id"] == "batch_001"

    shutil.copytree(RAW, BACKUP)

# Reuse original dimension snapshots from S3

for dataset, filename in [
    ("customers", "customers.json"),
    ("products", "products.csv")
]:

    key = (
        f"bronze/{dataset}/"
        f"batch_id=batch_001/{filename}"
    )

    s3.download_file(
        BUCKET,
        key,
        str(RAW / filename)
    )

# Deduplicate customers for new order generation

customers = {}

with open(RAW / "customers.json") as f:

    for line in f:

        customer = json.loads(line)

        customers[customer["customer_id"]] = customer

with open(RAW / "products.csv") as f:

    products = list(csv.DictReader(f))

# Write clean dimension snapshots

with open(RAW / "customers.json", "w") as f:

    for customer in customers.values():

        f.write(json.dumps(customer) + "\n")

orders = []
payments = []

start = datetime(2026, 7, 1)

for i in range(1, 2501):

    order_id = f"ORD{50000 + i:08d}"

    payment_id = f"PAY{50000 + i:08d}"

    customer_id = random.choice(
        list(customers.keys())
    )

    product = random.choice(products)

    quantity = random.randint(1, 5)

    price = int(float(product["unit_price"]))

    timestamp = start + timedelta(
        days=random.randint(0, 30),
        seconds=random.randint(0, 86399)
    )

    status = random.choices(
        ["DELIVERED", "SHIPPED", "PENDING", "CANCELLED"],
        weights=[70, 15, 10, 5]
    )[0]

    if status in ["DELIVERED", "SHIPPED"]:

        payment_status = "SUCCESS"

    elif status == "CANCELLED":

        payment_status = random.choice(
            ["FAILED", "REFUNDED"]
        )

    else:

        payment_status = random.choice(
            ["SUCCESS", "PENDING", "FAILED"]
        )

    orders.append({

        "order_id": order_id,

        "customer_id": customer_id,

        "product_id": product["product_id"],

        "quantity": quantity,

        "unit_price": price,

        "order_date": timestamp.strftime("%Y-%m-%d"),

        "order_status": status,

        "updated_at": (
            timestamp + timedelta(hours=2)
        ).strftime("%Y-%m-%d %H:%M:%S")
    })

    payments.append({

        "payment_id": payment_id,

        "order_id": order_id,

        "payment_method": random.choice([
            "UPI",
            "CREDIT_CARD",
            "DEBIT_CARD",
            "NET_BANKING",
            "COD"
        ]),

        "payment_status": payment_status,

        "payment_amount": quantity * price,

        "payment_date": (
            timestamp + timedelta(minutes=10)
        ).strftime("%Y-%m-%d %H:%M:%S")
    })

with open(RAW / "orders.csv", "w", newline="") as f:

    writer = csv.DictWriter(
        f,
        fieldnames=list(orders[0].keys())
    )

    writer.writeheader()
    writer.writerows(orders)

with open(RAW / "payments.json", "w") as f:

    for payment in payments:

        f.write(json.dumps(payment) + "\n")

counts = {

    "customers": len(customers),

    "products": len(products),

    "orders": len(orders),

    "payments": len(payments)
}

manifest = {

    "seed": 43,

    "batch_id": BATCH_ID,

    "base_record_counts": counts,

    "generated_record_counts": counts,

    "injected_quality_issues": {}
}

with open(RAW / "generation_manifest.json", "w") as f:

    json.dump(manifest, f, indent=2)

print("========== INCREMENTAL DATASET ==========")

print("Batch ID:", BATCH_ID)

for name, count in counts.items():

    print(f"{name}: {count}")

print("Total Records:", sum(counts.values()))

print("First Order ID:", orders[0]["order_id"])

print("Last Order ID:", orders[-1]["order_id"])

print("Original Batch Backup:", BACKUP)

print("INCREMENTAL DATA GENERATION: SUCCESS")
