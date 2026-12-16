
import csv
import json
import random
from pathlib import Path
from datetime import datetime, timedelta

from faker import Faker

# Reproducibility
SEED = 42

random.seed(SEED)
Faker.seed(SEED)

fake = Faker("en_IN")

BASE_DIR = Path(__file__).resolve().parents[1]
OUTPUT_DIR = BASE_DIR / "data" / "raw"

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

NUM_CUSTOMERS = 5000
NUM_PRODUCTS = 200
NUM_ORDERS = 50000

START_DATE = datetime(2026, 1, 1)

LOCATIONS = [
    ("Mumbai", "Maharashtra"),
    ("Pune", "Maharashtra"),
    ("Ahmedabad", "Gujarat"),
    ("Surat", "Gujarat"),
    ("Jaipur", "Rajasthan"),
    ("New Delhi", "Delhi"),
    ("Bengaluru", "Karnataka"),
    ("Hyderabad", "Telangana"),
    ("Chennai", "Tamil Nadu"),
    ("Kolkata", "West Bengal")
]

CATEGORIES = {
    "Electronics": [
        "Laptop", "Mobile", "Headphones",
        "Keyboard", "Monitor"
    ],
    "Fashion": [
        "Shirt", "Jeans", "Shoes",
        "Jacket", "T-Shirt"
    ],
    "Home Appliances": [
        "Mixer", "Fan", "Microwave",
        "Iron", "Vacuum Cleaner"
    ],
    "Sports": [
        "Cricket Bat", "Football", "Dumbbell",
        "Yoga Mat", "Badminton Racket"
    ],
    "Books": [
        "Python Programming", "Data Engineering",
        "Machine Learning", "SQL Guide", "Statistics"
    ]
}

PRICE_RANGES = {
    "Electronics": (1000, 90000),
    "Fashion": (300, 5000),
    "Home Appliances": (1000, 25000),
    "Sports": (200, 8000),
    "Books": (150, 2500)
}

quality_manifest = {}


def random_date(days=180):
    return START_DATE + timedelta(
        days=random.randint(0, days),
        seconds=random.randint(0, 86399)
    )


def write_csv(filename, records):
    path = OUTPUT_DIR / filename

    with path.open(
        "w", newline="", encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=list(records[0].keys())
        )

        writer.writeheader()
        writer.writerows(records)

    print(f"{filename}: {len(records):,} records")


def write_json(filename, records):
    path = OUTPUT_DIR / filename

    with path.open("w", encoding="utf-8") as file:
        for record in records:
            file.write(
                json.dumps(record, ensure_ascii=False)
                + "\n"
            )

    print(f"{filename}: {len(records):,} records")


def inject(records, field, value, count, available=None):
    if available is None:
        available = list(range(len(records)))

    selected = random.sample(available, count)
    selected_set = set(selected)

    for index in selected:
        records[index][field] = value

    return [
        i for i in available
        if i not in selected_set
    ]


# ==========================================
# CUSTOMERS
# ==========================================

print("\n========== GENERATING CUSTOMERS ==========")

customers = []

for i in range(1, NUM_CUSTOMERS + 1):

    city, state = random.choice(LOCATIONS)

    customers.append({
        "customer_id": f"CUST{i:06d}",
        "customer_name": fake.name(),
        "email": f"customer{i}@example.com",
        "city": city,
        "state": state,
        "registration_date": (
            START_DATE - timedelta(
                days=random.randint(1, 1000)
            )
        ).strftime("%Y-%m-%d"),
        "customer_segment": random.choice([
            "Regular", "Premium", "New"
        ])
    })


# ==========================================
# PRODUCTS
# ==========================================

print("\n========== GENERATING PRODUCTS ==========")

products = []

for i in range(1, NUM_PRODUCTS + 1):

    category = random.choice(list(CATEGORIES))

    product_name = random.choice(
        CATEGORIES[category]
    )

    min_price, max_price = PRICE_RANGES[category]

    products.append({
        "product_id": f"PROD{i:04d}",
        "product_name": f"{product_name} Model {i}",
        "category": category,
        "brand": random.choice([
            "Nova", "Apex", "Urban",
            "Vertex", "Prime"
        ]),
        "unit_price": random.randint(
            min_price, max_price
        ),
        "stock_quantity": random.randint(0, 1000)
    })


# ==========================================
# ORDERS AND PAYMENTS
# ==========================================

print("\n========== GENERATING TRANSACTIONS ==========")

orders = []
payments = []

for i in range(1, NUM_ORDERS + 1):

    customer = random.choice(customers)
    product = random.choice(products)

    order_id = f"ORD{i:08d}"
    quantity = random.randint(1, 5)
    price = product["unit_price"]
    order_date = random_date()

    order_status = random.choices(
        ["DELIVERED", "SHIPPED", "PENDING", "CANCELLED"],
        weights=[70, 15, 10, 5],
        k=1
    )[0]

    orders.append({
        "order_id": order_id,
        "customer_id": customer["customer_id"],
        "product_id": product["product_id"],
        "quantity": quantity,
        "unit_price": price,
        "order_date": order_date.strftime("%Y-%m-%d"),
        "order_status": order_status,
        "updated_at": (
            order_date + timedelta(hours=2)
        ).strftime("%Y-%m-%d %H:%M:%S")
    })

    if order_status in ["DELIVERED", "SHIPPED"]:
        payment_status = "SUCCESS"

    elif order_status == "CANCELLED":
        payment_status = random.choice([
            "FAILED", "REFUNDED"
        ])

    else:
        payment_status = random.choice([
            "SUCCESS", "PENDING", "FAILED"
        ])

    payments.append({
        "payment_id": f"PAY{i:08d}",
        "order_id": order_id,
        "payment_method": random.choice([
            "UPI", "CREDIT_CARD", "DEBIT_CARD",
            "NET_BANKING", "COD"
        ]),
        "payment_status": payment_status,
        "payment_amount": quantity * price,
        "payment_date": (
            order_date + timedelta(minutes=10)
        ).strftime("%Y-%m-%d %H:%M:%S")
    })


# ==========================================
# INJECT ORDER QUALITY ISSUES
# ==========================================

print("\n========== INJECTING DATA QUALITY ISSUES ==========")

available = list(range(len(orders)))

order_issues = [
    ("missing_customer_id", "customer_id", "", 300),
    ("invalid_order_date", "order_date", "INVALID_DATE", 200),
    ("negative_quantity", "quantity", -3, 250),
    ("zero_quantity", "quantity", 0, 100),
    ("orphan_customer", "customer_id", "CUST999999", 200),
    ("orphan_product", "product_id", "PROD9999", 150),
    ("negative_price", "unit_price", -500, 100)
]

for issue, field, value, count in order_issues:

    available = inject(
        orders, field, value, count, available
    )

    quality_manifest[issue] = count

    print(f"{issue}: {count}")

# Formatting issues: recoverable through cleaning

format_indices = random.sample(available, 400)

for index in format_indices:
    status = orders[index]["order_status"]
    orders[index]["order_status"] = (
        f"  {status.lower()}  "
    )

quality_manifest["inconsistent_status"] = 400

# Duplicates sampled from unmodified order records

clean_indices = list(
    set(available) - set(format_indices)
)

duplicate_orders = [
    orders[i].copy()
    for i in random.sample(sorted(clean_indices), 500)
]

orders.extend(duplicate_orders)

quality_manifest["duplicate_orders"] = 500


# ==========================================
# CUSTOMER QUALITY ISSUES
# ==========================================

available_customers = inject(
    customers, "email", None, 100
)

customers.extend([
    customers[i].copy()
    for i in random.sample(available_customers, 50)
])

quality_manifest["missing_customer_email"] = 100
quality_manifest["duplicate_customers"] = 50


# ==========================================
# PAYMENT QUALITY ISSUES
# ==========================================

available_payments = inject(
    payments, "order_id", "ORD99999999", 100
)

mismatch_indices = random.sample(
    available_payments, 200
)

for index in mismatch_indices:
    payments[index]["payment_amount"] += 999

clean_payment_indices = sorted(
    set(available_payments) - set(mismatch_indices)
)

payments.extend([
    payments[i].copy()
    for i in random.sample(clean_payment_indices, 300)
])

quality_manifest["orphan_payments"] = 100
quality_manifest["payment_amount_mismatch"] = 200
quality_manifest["duplicate_payments"] = 300


# ==========================================
# SHUFFLE AND EXPORT
# ==========================================

random.shuffle(orders)
random.shuffle(customers)
random.shuffle(products)
random.shuffle(payments)

print("\n========== WRITING DATASETS ==========")

write_csv("orders.csv", orders)
write_json("customers.json", customers)
write_csv("products.csv", products)
write_json("payments.json", payments)

manifest = {
    "seed": SEED,
    "batch_id": "batch_001",
    "base_record_counts": {
        "orders": NUM_ORDERS,
        "customers": NUM_CUSTOMERS,
        "products": NUM_PRODUCTS,
        "payments": NUM_ORDERS
    },
    "generated_record_counts": {
        "orders": len(orders),
        "customers": len(customers),
        "products": len(products),
        "payments": len(payments)
    },
    "injected_quality_issues": quality_manifest
}

with (OUTPUT_DIR / "generation_manifest.json").open(
    "w", encoding="utf-8"
) as file:
    json.dump(manifest, file, indent=4)

print("\n========== VALIDATION ==========")

assert len(orders) == 50500
assert len(customers) == 5050
assert len(products) == 200
assert len(payments) == 50300

print("Total Records:", sum([
    len(orders),
    len(customers),
    len(products),
    len(payments)
]))

print("All dataset generation assertions passed!")
print("Output Directory:", OUTPUT_DIR)
print("Dataset generation completed successfully!")
