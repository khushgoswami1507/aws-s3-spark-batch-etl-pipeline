
from pyspark.sql import functions as F

from transform_utils import (
    missing,
    normalize_text,
    add_rejection_reasons,
    split_valid_invalid,
    deduplicate
)


VALID_PAYMENT_METHODS = [
    "UPI",
    "CREDIT_CARD",
    "DEBIT_CARD",
    "NET_BANKING",
    "COD"
]


VALID_PAYMENT_STATUSES = [
    "SUCCESS",
    "FAILED",
    "PENDING",
    "REFUNDED"
]


def clean_payments(
    raw,
    raw_orders,
    clean_orders
):

    # Preserve original parsed source values
    df = raw.withColumn(
        "raw_record",
        F.to_json(
            F.struct(*raw.columns),
            {"ignoreNullFields": "false"}
        )
    )

    # Normalize and cast columns
    df = (
        df

        .withColumn(
            "payment_id",
            normalize_text("payment_id")
        )

        .withColumn(
            "order_id",
            normalize_text("order_id")
        )

        .withColumn(
            "payment_method",
            F.upper(
                normalize_text("payment_method")
            )
        )

        .withColumn(
            "payment_status",
            F.upper(
                normalize_text("payment_status")
            )
        )

        .withColumn(
            "payment_amount",
            F.expr(
                "try_cast(payment_amount AS DECIMAL(28,2))"
            )
        )

        .withColumn(
            "payment_date",
            F.expr(
                "try_cast(payment_date AS TIMESTAMP)"
            )
        )
    )

    # Separate exact duplicate payment records
    # before business validation.
    #
    # Current dataset contains exact duplicates.
    # Conflicting versions require a separate policy.

    unique, duplicates = deduplicate(
        df,
        "payment_id",
        [
            F.col("payment_date").desc_nulls_last()
        ]
    )

    # Bronze order lookup
    bronze_order_keys = (
        raw_orders

        .select(
            normalize_text("order_id").alias("order_id")
        )

        .filter(F.col("order_id").isNotNull())

        .distinct()

        .withColumn(
            "_bronze_order_exists",
            F.lit(True)
        )
    )

    # Silver order lookup
    silver_order_lookup = (
        clean_orders

        .select(
            "order_id",
            "order_status",
            "order_date",

            F.col("total_amount").alias(
                "expected_order_amount"
            )
        )

        .withColumn(
            "_silver_order_exists",
            F.lit(True)
        )
    )

    # Do not force broadcast on transaction tables.
    # Let Spark choose the join strategy.
    joined = (
        unique

        .join(
            bronze_order_keys,
            "order_id",
            "left"
        )

        .join(
            silver_order_lookup,
            "order_id",
            "left"
        )
    )

    rules = [

        (
            missing("payment_id"),
            "MISSING_PAYMENT_ID"
        ),

        (
            missing("order_id"),
            "MISSING_ORDER_ID"
        ),

        (
            F.col("payment_date").isNull(),
            "INVALID_PAYMENT_DATE"
        ),

        (
            F.col("payment_amount").isNull()
            | (F.col("payment_amount") <= 0),
            "INVALID_PAYMENT_AMOUNT"
        ),

        (
            F.col("payment_method").isNull()
            | ~F.col("payment_method").isin(
                VALID_PAYMENT_METHODS
            ),
            "INVALID_PAYMENT_METHOD"
        ),

        (
            F.col("payment_status").isNull()
            | ~F.col("payment_status").isin(
                VALID_PAYMENT_STATUSES
            ),
            "INVALID_PAYMENT_STATUS"
        ),

        (
            ~missing("order_id")
            & F.col("_bronze_order_exists").isNull(),
            "ORPHAN_ORDER"
        ),

        (
            F.col("_bronze_order_exists").isNotNull()
            & F.col("_silver_order_exists").isNull(),
            "INVALID_LINKED_ORDER"
        ),

        (
            F.col("_silver_order_exists").isNotNull()

            & (
                F.col("payment_amount")
                != F.col("expected_order_amount")
            ),

            "PAYMENT_AMOUNT_MISMATCH"
        )
    ]

    joined = add_rejection_reasons(
        joined,
        rules
    )

    joined = joined.drop(
        "_bronze_order_exists",
        "_silver_order_exists"
    )

    valid, invalid = split_valid_invalid(
        joined
    )

    rejected = invalid.unionByName(
        duplicates,
        allowMissingColumns=True
    )

    valid = (
        valid

        .withColumn(
            "payment_year",
            F.year("payment_date")
        )

        .withColumn(
            "payment_month",
            F.month("payment_date")
        )

        .withColumn(
            "successful_payment_amount",

            F.when(
                F.col("payment_status") == "SUCCESS",
                F.col("payment_amount")
            ).otherwise(
                F.lit(0).cast("decimal(28,2)")
            )
        )

        .drop("raw_record")
    )

    return valid, rejected
