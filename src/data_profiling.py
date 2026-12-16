
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from bronze_reader import read_bronze
from schemas import PRIMARY_KEYS


def missing(column):

    return (
        F.col(column).isNull()
        | (F.trim(F.col(column)) == "")
    )


def count_if(condition):

    return F.count(
        F.when(condition, 1)
    )


def profile_dataset(name, df, expected_count):

    primary_key = PRIMARY_KEYS[name]

    print(f"\n{'=' * 55}")
    print(f"DATASET: {name.upper()}")
    print(f"{'=' * 55}")

    df.printSchema()

    summary = df.agg(

        F.count("*").alias("total_records"),

        F.countDistinct(
            F.when(
                ~missing(primary_key),
                F.col(primary_key)
            )
        ).alias("distinct_keys"),

        count_if(
            missing(primary_key)
        ).alias("missing_keys")

    ).first()

    total = summary["total_records"]
    distinct = summary["distinct_keys"]
    missing_keys = summary["missing_keys"]

    duplicates = total - distinct - missing_keys

    print("Total Records:", total)
    print("Distinct Primary Keys:", distinct)
    print("Missing Primary Keys:", missing_keys)
    print("Duplicate Records:", duplicates)

    assert total == expected_count, (
        f"{name}: record count mismatch"
    )

    print("Manifest Record Count: PASSED")

    print("\nColumn-wise Missing Values:")

    df.agg(*[
        count_if(missing(column)).alias(column)
        for column in df.columns
    ]).show(truncate=False)

    print("Sample Records:")

    df.show(3, truncate=False)


def profile_orders(orders, customers, products):

    print("\n========== ORDER QUALITY PROFILE ==========")

    unique_orders = orders.dropDuplicates(["order_id"])

    quantity = F.expr(
        "try_cast(quantity AS INT)"
    )

    price = F.expr(
        "try_cast(unit_price AS DECIMAL(18,2))"
    )

    order_date = F.expr(
        "try_cast(order_date AS DATE)"
    )

    normalized_status = F.upper(
        F.trim(F.col("order_status"))
    )

    metrics = unique_orders.agg(

        count_if(
            missing("customer_id")
        ).alias("missing_customer_id"),

        count_if(
            ~missing("order_date")
            & order_date.isNull()
        ).alias("invalid_order_date"),

        count_if(
            quantity < 0
        ).alias("negative_quantity"),

        count_if(
            quantity == 0
        ).alias("zero_quantity"),

        count_if(
            price < 0
        ).alias("negative_price"),

        count_if(
            F.col("order_status") != normalized_status
        ).alias("inconsistent_status")

    ).first().asDict()

    customer_keys = customers.select(
        "customer_id"
    ).distinct()

    product_keys = products.select(
        "product_id"
    ).distinct()

    orphan_customers = (
        unique_orders
        .filter(~missing("customer_id"))
        .join(
            customer_keys,
            "customer_id",
            "left_anti"
        )
        .count()
    )

    orphan_products = (
        unique_orders
        .filter(~missing("product_id"))
        .join(
            product_keys,
            "product_id",
            "left_anti"
        )
        .count()
    )

    metrics["orphan_customer"] = orphan_customers
    metrics["orphan_product"] = orphan_products

    for name, value in metrics.items():
        print(f"{name}: {value}")

    print("\nNormalized Order Status Distribution:")

    (
        unique_orders
        .withColumn(
            "normalized_status",
            normalized_status
        )
        .groupBy("normalized_status")
        .count()
        .orderBy(F.desc("count"))
        .show()
    )


def profile_payments(payments, orders):

    print("\n========== PAYMENT QUALITY PROFILE ==========")

    unique_payments = payments.dropDuplicates(
        ["payment_id"]
    )

    unique_orders = orders.dropDuplicates(
        ["order_id"]
    )

    orphan_payments = (

        unique_payments

        .filter(~missing("order_id"))

        .join(
            unique_orders.select("order_id"),
            "order_id",
            "left_anti"
        )

        .count()
    )

    print("Orphan Payments:", orphan_payments)

    order_amounts = unique_orders.select(

        "order_id",

        (
            F.expr("try_cast(quantity AS INT)")
            *
            F.expr(
                "try_cast(unit_price AS DECIMAL(18,2))"
            )
        ).alias("expected_amount")

    )

    mismatches = (

        unique_payments

        .join(
            order_amounts,
            "order_id",
            "inner"
        )

        .filter(
            F.expr(
                "try_cast(payment_amount AS DECIMAL(18,2))"
            ) != F.col("expected_amount")
        )

        .count()
    )

    print(
        "Observed Payment Amount Mismatches:",
        mismatches
    )

    print("\nPayment Status Distribution:")

    (
        unique_payments
        .groupBy("payment_status")
        .count()
        .orderBy(F.desc("count"))
        .show()
    )


def main(batch_id):

    spark = (
        SparkSession.builder
        .appName("RetailDataProfiling")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    dataframes = {}

    try:

        print("Batch ID:", batch_id)
        print("Spark Version:", spark.version)

        print(
            "ANSI Mode:",
            spark.conf.get("spark.sql.ansi.enabled")
        )

        dataframes, manifest = read_bronze(
            spark, batch_id
        )

        expected_counts = {
            file["dataset"]: file["records"]
            for file in manifest["files"]
        }

        # Reuse DataFrames across profiling actions.
        for df in dataframes.values():
            df.cache()

        for name, df in dataframes.items():

            profile_dataset(
                name,
                df,
                expected_counts[name]
            )

        profile_orders(
            dataframes["orders"],
            dataframes["customers"],
            dataframes["products"]
        )

        profile_payments(
            dataframes["payments"],
            dataframes["orders"]
        )

        print("\n========== FINAL SUMMARY ==========")

        print("Batch ID:", batch_id)

        print(
            "Total Records Verified:",
            sum(expected_counts.values())
        )

        print("Datasets Verified:", len(dataframes))
        print("DATA PROFILING STATUS: SUCCESS")

    finally:

        for df in dataframes.values():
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

