
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from bronze_reader import read_bronze

from silver_master_data import (
    clean_customers,
    clean_products
)

from silver_orders import (
    clean_orders,
    enrich_orders
)


def main(batch_id):

    spark = (
        SparkSession.builder
        .appName("SilverOrderValidation")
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

        orders, rejected = clean_orders(
            raw["orders"],
            customers,
            products
        )

        orders.cache()
        rejected.cache()

        cached.extend([
            orders,
            rejected
        ])

        raw_count = raw["orders"].count()

        valid_count = orders.count()

        rejected_count = rejected.count()

        duplicate_count = rejected.filter(
            F.array_contains(
                "rejection_reasons",
                "DUPLICATE_PRIMARY_KEY"
            )
        ).count()

        invalid_count = (
            rejected_count - duplicate_count
        )

        normalized_count = orders.filter(
            F.col("status_normalized")
        ).count()

        distinct_keys = orders.select(
            "order_id"
        ).distinct().count()

        print("\n========== ORDER RECONCILIATION ==========")

        print("Raw Orders:", raw_count)

        print("Valid Orders:", valid_count)

        print("Invalid Orders:", invalid_count)

        print("Duplicate Orders:", duplicate_count)

        print("Total Rejected Orders:", rejected_count)

        print("Normalized Status Records:", normalized_count)

        print("Distinct Valid Order IDs:", distinct_keys)

        assert raw_count == (
            valid_count + rejected_count
        )

        assert valid_count == distinct_keys

        print("Record Reconciliation: PASSED")

        print("Primary Key Uniqueness: PASSED")

        print("\n========== REJECTION REASONS ==========")

        reason_counts = (

            rejected

            .select(
                F.explode(
                    "rejection_reasons"
                ).alias("reason")
            )

            .groupBy("reason")

            .count()

            .orderBy(F.desc("count"), "reason")

        )

        reason_counts.show(truncate=False)

        print("\n========== QUARANTINE SAMPLES ==========")

        (
            rejected
            .select(
                "order_id",
                "rejection_reasons"
            )
            .show(10, truncate=False)
        )

        print("\nOriginal Raw Record Sample:")

        (
            rejected
            .select("raw_record")
            .show(1, truncate=False, vertical=True)
        )

        print("\n========== CLEAN ORDER SCHEMA ==========")

        orders.printSchema()

        print("\n========== ENRICHED ORDERS ==========")

        enriched = enrich_orders(
            orders,
            customers,
            products
        )

        enriched.cache()

        cached.append(enriched)

        enriched_count = enriched.count()

        print("Orders Before Enrichment:", valid_count)

        print("Orders After Enrichment:", enriched_count)

        assert enriched_count == valid_count

        print("Enrichment Reconciliation: PASSED")

        enriched.select(
            "order_id",
            "customer_name",
            "city",
            "product_name",
            "category",
            "quantity",
            "unit_price",
            "total_amount"
        ).show(5, truncate=False)

        print("\n========== ORDER AMOUNT VALIDATION ==========")

        invalid_amounts = orders.filter(

            F.col("total_amount").isNull()

            | (
                F.col("total_amount") <= 0
            )

            | (
                F.col("total_amount")
                != F.col("quantity") * F.col("unit_price")
            )

        ).count()

        assert invalid_amounts == 0

        print("Incorrect Order Amounts:", invalid_amounts)

        print("Amount Validation: PASSED")

        print("\n========== ORDER STATUS DISTRIBUTION ==========")

        (
            orders
            .groupBy("order_status")
            .agg(
                F.count("*").alias("orders"),
                F.sum("total_amount").alias("order_value")
            )
            .orderBy(F.desc("orders"))
            .show(truncate=False)
        )

        print("\n========== BROADCAST JOIN PLAN ==========")

        # Use uncached inputs for the demonstration
        demo = enrich_orders(
            orders,
            customers,
            products
        ).select(
            "order_id",
            "customer_name",
            "product_name"
        )

        # Remove the enriched cache so the join plan
        # is visible rather than only a cached scan.
        enriched.unpersist()

        demo.explain(mode="formatted")

        if batch_id == "batch_001":

            assert raw_count == 50500

            assert valid_count == 48700

            assert invalid_count == 1300

            assert duplicate_count == 500

            assert rejected_count == 1800

            assert normalized_count == 400

        print("\n========== ORDER CLEANING SUMMARY ==========")

        print("Batch ID:", batch_id)

        print("Valid Orders:", valid_count)

        print("Rejected Orders:", rejected_count)

        print("Enriched Orders:", enriched_count)

        print("All Assertions: PASSED")

        print("ORDER CLEANING STATUS: SUCCESS")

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
