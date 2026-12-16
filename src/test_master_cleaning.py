
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from bronze_reader import read_bronze

from silver_master_data import (
    clean_customers,
    clean_products
)


def reconcile(name, raw, valid, rejected, key):

    raw_count = raw.count()
    valid_count = valid.count()
    rejected_count = rejected.count()

    distinct_keys = valid.select(key).distinct().count()

    print(f"\n========== {name.upper()} RECONCILIATION ==========")

    print("Raw Records:", raw_count)
    print("Valid Records:", valid_count)
    print("Rejected Records:", rejected_count)
    print("Distinct Valid Keys:", distinct_keys)

    assert raw_count == valid_count + rejected_count

    assert valid_count == distinct_keys

    print("Record Reconciliation: PASSED")
    print("Primary Key Uniqueness: PASSED")

    print("\nRejection Reason Distribution:")

    (
        rejected
        .select(
            F.explode(
                "rejection_reasons"
            ).alias("reason")
        )
        .groupBy("reason")
        .count()
        .show(truncate=False)
    )

    return valid_count, rejected_count


def main(batch_id):

    spark = (
        SparkSession.builder
        .appName("SilverMasterDataValidation")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    cached = []

    try:

        raw, manifest = read_bronze(
            spark,
            batch_id
        )

        customers, rejected_customers = (
            clean_customers(raw["customers"])
        )

        products, rejected_products = (
            clean_products(raw["products"])
        )

        cached = [
            customers,
            rejected_customers,
            products,
            rejected_products
        ]

        for df in cached:
            df.cache()

        customer_count, customer_rejected = reconcile(
            "customers",
            raw["customers"],
            customers,
            rejected_customers,
            "customer_id"
        )

        missing_email_count = customers.filter(
            F.col("email_missing")
        ).count()

        print(
            "Customers With Missing Email:",
            missing_email_count
        )

        print("\nClean Customer Schema:")

        customers.printSchema()

        print("\nMissing Email Flag Samples:")

        (
            customers
            .filter(F.col("email_missing"))
            .select(
                "customer_id",
                "email",
                "email_missing"
            )
            .show(5)
        )

        product_count, product_rejected = reconcile(
            "products",
            raw["products"],
            products,
            rejected_products,
            "product_id"
        )

        print("\nClean Product Schema:")

        products.printSchema()

        print("\nClean Product Samples:")

        products.show(5, truncate=False)

        # Assertions specific to synthetic batch_001

        if batch_id == "batch_001":

            assert customer_count == 5000
            assert customer_rejected == 50

            assert missing_email_count == 100

            assert product_count == 200
            assert product_rejected == 0

        print("\n========== MASTER DATA SUMMARY ==========")

        print("Batch ID:", batch_id)

        print(
            "Total Valid Master Records:",
            customer_count + product_count
        )

        print(
            "Total Rejected Master Records:",
            customer_rejected + product_rejected
        )

        print("All Assertions: PASSED")

        print("MASTER DATA VALIDATION: SUCCESS")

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
