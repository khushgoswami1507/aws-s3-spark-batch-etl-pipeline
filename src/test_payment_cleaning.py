
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from bronze_reader import read_bronze

from silver_master_data import (
    clean_customers,
    clean_products
)

from silver_orders import clean_orders

from silver_payments import clean_payments


def main(batch_id):

    spark = (
        SparkSession.builder
        .appName("SilverPaymentValidation")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    cached = []

    try:

        raw, manifest = read_bronze(
            spark,
            batch_id
        )

        customers, _ = clean_customers(
            raw["customers"]
        )

        products, _ = clean_products(
            raw["products"]
        )

        customers.cache()
        products.cache()

        cached.extend([
            customers,
            products
        ])

        orders, rejected_orders = clean_orders(
            raw["orders"],
            customers,
            products
        )

        orders.cache()
        cached.append(orders)

        payments, rejected = clean_payments(
            raw["payments"],
            raw["orders"],
            orders
        )

        payments.cache()
        rejected.cache()

        cached.extend([
            payments,
            rejected
        ])

        raw_count = raw["payments"].count()

        valid_count = payments.count()

        rejected_count = rejected.count()

        distinct_keys = (
            payments
            .select("payment_id")
            .distinct()
            .count()
        )

        duplicate_count = rejected.filter(
            F.array_contains(
                "rejection_reasons",
                "DUPLICATE_PRIMARY_KEY"
            )
        ).count()

        orphan_count = rejected.filter(
            F.array_contains(
                "rejection_reasons",
                "ORPHAN_ORDER"
            )
        ).count()

        invalid_linked_count = rejected.filter(
            F.array_contains(
                "rejection_reasons",
                "INVALID_LINKED_ORDER"
            )
        ).count()

        mismatch_count = rejected.filter(
            F.array_contains(
                "rejection_reasons",
                "PAYMENT_AMOUNT_MISMATCH"
            )
        ).count()

        print("\n========== PAYMENT RECONCILIATION ==========")

        print("Raw Payments:", raw_count)

        print("Valid Payments:", valid_count)

        print("Rejected Payments:", rejected_count)

        print("Duplicate Payments:", duplicate_count)

        print("Distinct Valid Payment IDs:", distinct_keys)

        assert raw_count == (
            valid_count + rejected_count
        )

        assert valid_count == distinct_keys

        print("Record Reconciliation: PASSED")

        print("Primary Key Uniqueness: PASSED")

        print("\n========== PAYMENT QUALITY ANALYSIS ==========")

        print("Orphan Payments:", orphan_count)

        print(
            "Payments Linked To Invalid Orders:",
            invalid_linked_count
        )

        print(
            "Amount Mismatches Against Valid Orders:",
            mismatch_count
        )

        print(
            "Invalid Non-Duplicate Payments:",
            rejected_count - duplicate_count
        )

        print("\n========== PAYMENT REJECTION REASONS ==========")

        (
            rejected

            .select(
                F.explode(
                    "rejection_reasons"
                ).alias("reason")
            )

            .groupBy("reason")

            .count()

            .orderBy(F.desc("count"), "reason")

            .show(truncate=False)
        )

        print("\n========== PAYMENT QUARANTINE SAMPLES ==========")

        (
            rejected

            .filter(
                ~F.array_contains(
                    "rejection_reasons",
                    "DUPLICATE_PRIMARY_KEY"
                )
            )

            .select(
                "payment_id",
                "order_id",
                "payment_amount",
                "expected_order_amount",
                "rejection_reasons"
            )

            .show(10, truncate=False)
        )

        print("\n========== CLEAN PAYMENT SCHEMA ==========")

        payments.printSchema()

        print("\n========== PAYMENT STATUS ANALYTICS ==========")

        (
            payments

            .groupBy("payment_status")

            .agg(

                F.count("*").alias(
                    "payment_count"
                ),

                F.sum("payment_amount").alias(
                    "total_payment_amount"
                ),

                F.sum(
                    "successful_payment_amount"
                ).alias(
                    "successful_amount"
                )
            )

            .orderBy(F.desc("payment_count"))

            .show(truncate=False)
        )

        print("\n========== PAYMENT METHOD ANALYTICS ==========")

        (
            payments

            .groupBy("payment_method")

            .agg(

                F.count("*").alias(
                    "payment_count"
                ),

                F.sum(
                    "successful_payment_amount"
                ).alias(
                    "successful_amount"
                )
            )

            .orderBy(F.desc("payment_count"))

            .show(truncate=False)
        )

        print("\n========== PAYMENT INTEGRITY CHECKS ==========")

        remaining_orphans = (
            payments

            .join(
                orders.select("order_id"),
                "order_id",
                "left_anti"
            )

            .count()
        )

        remaining_mismatches = payments.filter(

            F.col("expected_order_amount").isNull()

            | (
                F.col("payment_amount")
                != F.col("expected_order_amount")
            )

        ).count()

        incorrect_success_amounts = payments.filter(

            (
                (F.col("payment_status") != "SUCCESS")

                & (
                    F.col("successful_payment_amount") != 0
                )
            )

            |

            (
                (F.col("payment_status") == "SUCCESS")

                & (
                    F.col("successful_payment_amount")
                    != F.col("payment_amount")
                )
            )

        ).count()

        print(
            "Remaining Orphan Payments:",
            remaining_orphans
        )

        print(
            "Remaining Amount Mismatches:",
            remaining_mismatches
        )

        print(
            "Incorrect Successful Amounts:",
            incorrect_success_amounts
        )

        assert remaining_orphans == 0

        assert remaining_mismatches == 0

        assert incorrect_success_amounts == 0

        print("Payment Integrity: PASSED")

        if batch_id == "batch_001":

            assert raw_count == 50300

            assert duplicate_count == 300

            assert orphan_count == 100

            assert 0 < mismatch_count <= 200

            assert 0 < invalid_linked_count <= 1300

            assert rejected_count == (
                duplicate_count
                + orphan_count
                + invalid_linked_count
                + mismatch_count
            )

        print("\n========== PAYMENT CLEANING SUMMARY ==========")

        print("Batch ID:", batch_id)

        print("Raw Payments:", raw_count)

        print("Valid Payments:", valid_count)

        print("Rejected Payments:", rejected_count)

        print("All Assertions: PASSED")

        print("PAYMENT CLEANING STATUS: SUCCESS")

    finally:

        for df in cached:
            df.unpersist()

        spark.stop()


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--batch-id",
        required=True
    )

    args = parser.parse_args()

    main(args.batch_id)
