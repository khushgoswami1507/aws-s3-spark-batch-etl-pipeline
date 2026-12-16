
from pyspark.sql import functions as F

from transform_utils import (
    missing,
    normalize_text,
    add_rejection_reasons,
    split_valid_invalid,
    deduplicate
)


def clean_customers(raw):

    df = (
        raw

        .withColumn(
            "customer_id",
            normalize_text("customer_id")
        )

        .withColumn(
            "customer_name",
            normalize_text("customer_name")
        )

        .withColumn(
            "email",
            F.lower(normalize_text("email"))
        )

        .withColumn(
            "city",
            normalize_text("city")
        )

        .withColumn(
            "state",
            normalize_text("state")
        )

        .withColumn(
            "customer_segment",
            F.upper(
                normalize_text("customer_segment")
            )
        )

        .withColumn(
            "registration_date_raw",
            F.col("registration_date")
        )

        .withColumn(
            "registration_date",
            F.expr(
                "try_cast(registration_date AS DATE)"
            )
        )

        .withColumn(
            "email_missing",
            missing("email")
        )
    )

    rules = [

        (
            missing("customer_id"),
            "MISSING_CUSTOMER_ID"
        ),

        (
            missing("customer_name"),
            "MISSING_CUSTOMER_NAME"
        ),

        (
            F.col("registration_date").isNull(),
            "INVALID_REGISTRATION_DATE"
        )
    ]

    df = add_rejection_reasons(df, rules)

    candidates, invalid = split_valid_invalid(df)

    valid, duplicates = deduplicate(
        candidates,
        "customer_id"
    )

    valid = valid.drop("registration_date_raw")

    rejected = invalid.unionByName(duplicates)

    return valid, rejected


def clean_products(raw):

    df = (
        raw

        .withColumn(
            "product_id",
            normalize_text("product_id")
        )

        .withColumn(
            "product_name",
            normalize_text("product_name")
        )

        .withColumn(
            "category",
            normalize_text("category")
        )

        .withColumn(
            "brand",
            normalize_text("brand")
        )

        .withColumn(
            "unit_price_raw",
            F.col("unit_price")
        )

        .withColumn(
            "stock_quantity_raw",
            F.col("stock_quantity")
        )

        .withColumn(
            "unit_price",
            F.expr(
                "try_cast(unit_price AS DECIMAL(18,2))"
            )
        )

        .withColumn(
            "stock_quantity",
            F.expr(
                "try_cast(stock_quantity AS INT)"
            )
        )
    )

    rules = [

        (
            missing("product_id"),
            "MISSING_PRODUCT_ID"
        ),

        (
            missing("product_name"),
            "MISSING_PRODUCT_NAME"
        ),

        (
            F.col("unit_price").isNull()
            | (F.col("unit_price") <= 0),
            "INVALID_PRODUCT_PRICE"
        ),

        (
            F.col("stock_quantity").isNull()
            | (F.col("stock_quantity") < 0),
            "INVALID_STOCK_QUANTITY"
        )
    ]

    df = add_rejection_reasons(df, rules)

    candidates, invalid = split_valid_invalid(df)

    valid, duplicates = deduplicate(
        candidates,
        "product_id"
    )

    valid = valid.drop(
        "unit_price_raw",
        "stock_quantity_raw"
    )

    rejected = invalid.unionByName(duplicates)

    return valid, rejected
