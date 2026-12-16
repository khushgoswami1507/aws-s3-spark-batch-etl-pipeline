
from pyspark.sql import functions as F

from transform_utils import (
    missing,
    normalize_text,
    add_rejection_reasons,
    split_valid_invalid,
    deduplicate
)


VALID_STATUSES = [
    "DELIVERED",
    "SHIPPED",
    "PENDING",
    "CANCELLED"
]


def clean_orders(raw, customers, products):

    # Preserve original parsed source values
    df = raw.withColumn(
        "raw_record",
        F.to_json(
            F.struct(*raw.columns),
            {"ignoreNullFields": "false"}
        )
    )

    # Normalize and safely cast columns
    df = (
        df

        .withColumn(
            "order_id",
            normalize_text("order_id")
        )

        .withColumn(
            "customer_id",
            normalize_text("customer_id")
        )

        .withColumn(
            "product_id",
            normalize_text("product_id")
        )

        .withColumn(
            "order_status_raw",
            F.col("order_status")
        )

        .withColumn(
            "order_status",
            F.upper(
                normalize_text("order_status")
            )
        )

        .withColumn(
            "status_normalized",
            ~F.col("order_status_raw").eqNullSafe(
                F.col("order_status")
            )
        )

        .withColumn(
            "quantity",
            F.expr("try_cast(quantity AS INT)")
        )

        .withColumn(
            "unit_price",
            F.expr(
                "try_cast(unit_price AS DECIMAL(18,2))"
            )
        )

        .withColumn(
            "order_date",
            F.expr("try_cast(order_date AS DATE)")
        )

        .withColumn(
            "updated_at",
            F.expr(
                "try_cast(updated_at AS TIMESTAMP)"
            )
        )
    )

    # Prepare master data lookup tables
    customer_keys = (
        customers
        .select("customer_id")
        .withColumn(
            "_customer_exists",
            F.lit(True)
        )
    )

    product_keys = (
        products
        .select("product_id")
        .withColumn(
            "_product_exists",
            F.lit(True)
        )
    )

    # Referential integrity validation
    df = (
        df

        .join(
            F.broadcast(customer_keys),
            "customer_id",
            "left"
        )

        .join(
            F.broadcast(product_keys),
            "product_id",
            "left"
        )
    )

    rules = [

        (
            missing("order_id"),
            "MISSING_ORDER_ID"
        ),

        (
            missing("customer_id"),
            "MISSING_CUSTOMER_ID"
        ),

        (
            missing("product_id"),
            "MISSING_PRODUCT_ID"
        ),

        (
            F.col("order_date").isNull(),
            "INVALID_ORDER_DATE"
        ),

        (
            F.col("updated_at").isNull(),
            "INVALID_UPDATED_AT"
        ),

        (
            F.col("quantity").isNull(),
            "INVALID_QUANTITY"
        ),

        (
            F.col("quantity") < 0,
            "NEGATIVE_QUANTITY"
        ),

        (
            F.col("quantity") == 0,
            "ZERO_QUANTITY"
        ),

        (
            F.col("unit_price").isNull(),
            "INVALID_PRICE"
        ),

        (
            F.col("unit_price") < 0,
            "NEGATIVE_PRICE"
        ),

        (
            F.col("unit_price") == 0,
            "ZERO_PRICE"
        ),

        (
            F.col("order_status").isNull()
            | ~F.col("order_status").isin(
                VALID_STATUSES
            ),
            "INVALID_ORDER_STATUS"
        ),

        (
            ~missing("customer_id")
            & F.col("_customer_exists").isNull(),
            "ORPHAN_CUSTOMER"
        ),

        (
            ~missing("product_id")
            & F.col("_product_exists").isNull(),
            "ORPHAN_PRODUCT"
        )
    ]

    df = add_rejection_reasons(df, rules)

    df = df.drop(
        "_customer_exists",
        "_product_exists"
    )

    # Separate invalid records
    candidates, invalid = split_valid_invalid(df)

    # Retain latest valid order
    valid, duplicates = deduplicate(
        candidates,
        "order_id",
        [
            F.col("updated_at").desc_nulls_last()
        ]
    )

    # Combine invalid and duplicate records
    rejected = invalid.unionByName(duplicates)

    # Create derived business columns
    valid = (
        valid

        .withColumn(
            "total_amount",
            (
                F.col("quantity")
                * F.col("unit_price")
            ).cast("decimal(28,2)")
        )

        .withColumn(
            "order_year",
            F.year("order_date")
        )

        .withColumn(
            "order_month",
            F.month("order_date")
        )

        .drop(
            "raw_record",
            "order_status_raw"
        )
    )

    return valid, rejected


def enrich_orders(orders, customers, products):

    customer_dimension = customers.select(
        "customer_id",
        "customer_name",
        "city",
        "state",
        "customer_segment"
    )

    product_dimension = products.select(
        "product_id",
        "product_name",
        "category",
        "brand",

        F.col("unit_price").alias(
            "catalog_unit_price"
        )
    )

    enriched = (
        orders

        .join(
            F.broadcast(customer_dimension),
            "customer_id",
            "inner"
        )

        .join(
            F.broadcast(product_dimension),
            "product_id",
            "inner"
        )
    )

    return enriched
