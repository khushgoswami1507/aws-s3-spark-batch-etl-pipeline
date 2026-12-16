
import argparse
from datetime import datetime, timezone
from decimal import Decimal

import boto3

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from bronze_reader import CONFIG, BUCKET, REGION
from silver_reader import read_silver, load_silver_manifest

from silver_pipeline import read_json, write_json

from gold_fact import build_order_fact

from gold_sales import (
    build_daily_sales,
    build_monthly_sales
)

from gold_products import (
    build_product_performance,
    build_category_performance,
    build_top_category_products
)

from gold_customers import (
    build_customer_analytics,
    build_customer_segments,
    build_city_analytics
)

from gold_payments import (
    build_payment_analytics,
    build_payment_status_analytics,
    build_monthly_payment_analytics
)


KEYS = {
    "daily_sales": ["order_date"],
    "monthly_sales": ["sales_month"],
    "product_performance": ["product_id"],
    "category_performance": ["category"],
    "top_category_products": ["product_id"],
    "customer_analytics": ["customer_id"],
    "customer_segments": ["rfm_segment"],
    "city_analytics": ["city", "state"],
    "payment_analytics": ["payment_method"],
    "payment_status_analytics": ["payment_status"],
    "monthly_payment_analytics": ["payment_month"]
}

EXPECTED_BATCH_001 = {
    "daily_sales": 181,
    "monthly_sales": 6,
    "product_performance": 200,
    "category_performance": 5,
    "top_category_products": 25,
    "customer_analytics": 5000,
    "customer_segments": 7,
    "city_analytics": 10,
    "payment_analytics": 5,
    "payment_status_analytics": 4,
    "monthly_payment_analytics": 7
}


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def gold_path(dataset, batch_id):
    return (
        f"s3a://{BUCKET}/"
        f"{CONFIG['paths']['gold']}/"
        f"{dataset}/batch_id={batch_id}/"
    )


def total(df, column):
    return (
        df.agg(F.sum(column)).first()[0]
        or Decimal("0")
    )


def validate_keys(df, dataset):

    keys = KEYS[dataset]

    count = df.count()

    distinct_count = (
        df.select(*keys).distinct().count()
    )

    assert count == distinct_count, (
        f"Duplicate analytical keys: {dataset}"
    )

    for key in keys:

        assert df.filter(
            F.col(key).isNull()
        ).count() == 0, (
            f"Null key: {dataset}.{key}"
        )

    return count


def verify_existing(
    spark,
    existing,
    silver_manifest,
    batch_id
):

    assert existing["status"] == "SUCCESS"

    assert existing["batch_id"] == batch_id

    assert (
        existing["source_silver_manifest"]
        == silver_manifest
    )

    items = existing["datasets"]

    assert len(items) == len(KEYS)

    assert {
        item["dataset"] for item in items
    } == set(KEYS)

    total_rows = 0

    for item in items:

        name = item["dataset"]

        assert item["path"] == gold_path(
            name, batch_id
        )

        df = spark.read.parquet(item["path"])

        count = validate_keys(df, name)

        assert count == item["records"]

        if batch_id == "batch_001":

            assert count == EXPECTED_BATCH_001[name]

        for column, expected in item["totals"].items():

            assert Decimal(str(total(df, column))) == (
                Decimal(expected)
            )

        total_rows += count

        print(
            f"Existing Gold output verified: "
            f"{name} | rows={count}"
        )

    assert total_rows == existing["total_output_rows"]


def main(batch_id):

    spark = (
        SparkSession.builder
        .appName("RetailGoldETLPipeline")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    s3 = boto3.client("s3", region_name=REGION)

    started_at = utc_now()

    cached = []

    def cache(df):

        df.cache()

        cached.append(df)

        return df

    try:

        silver_manifest = load_silver_manifest(
            batch_id
        )

        commit_key = (
            f"{CONFIG['paths']['metadata']}/"
            f"gold/{batch_id}.json"
        )

        existing = read_json(s3, commit_key)

        if existing is not None:

            print("Existing Gold batch detected")

            verify_existing(
                spark,
                existing,
                silver_manifest,
                batch_id
            )

            print("Batch ID:", batch_id)

            print("GOLD PIPELINE STATUS: SKIPPED")

            return

        silver, manifest = read_silver(
            spark, batch_id
        )

        fact = cache(
            build_order_fact(
                silver["orders"],
                silver["payments"]
            )
        )

        daily = cache(
            build_daily_sales(spark, fact)
        )

        monthly = cache(
            build_monthly_sales(spark, daily)
        )

        products = cache(
            build_product_performance(
                spark,
                fact,
                silver["products"]
            )
        )

        categories = cache(
            build_category_performance(
                spark, products
            )
        )

        top_products = cache(
            build_top_category_products(products)
        )

        customers = cache(
            build_customer_analytics(
                spark,
                fact,
                silver["customers"]
            )
        )

        segments = cache(
            build_customer_segments(
                spark, customers
            )
        )

        cities = cache(
            build_city_analytics(
                spark, customers
            )
        )

        methods = cache(
            build_payment_analytics(
                spark, silver["payments"]
            )
        )

        statuses = cache(
            build_payment_status_analytics(
                spark, silver["payments"]
            )
        )

        monthly_payments = cache(
            build_monthly_payment_analytics(
                spark, silver["payments"]
            )
        )

        datasets = {
            "daily_sales": daily,
            "monthly_sales": monthly,
            "product_performance": products,
            "category_performance": categories,
            "top_category_products": top_products,
            "customer_analytics": customers,
            "customer_segments": segments,
            "city_analytics": cities,
            "payment_analytics": methods,
            "payment_status_analytics": statuses,
            "monthly_payment_analytics": monthly_payments
        }

        revenue = total(fact, "sales_revenue")

        successful_amount = total(
            silver["payments"],
            "successful_payment_amount"
        )

        order_count = silver["orders"].count()

        payment_count = silver["payments"].count()

        customer_count = silver["customers"].count()

        assert fact.count() == order_count

        assert fact.select(
            "order_id"
        ).distinct().count() == order_count

        assert total(
            fact, "successful_payment_amount"
        ) == successful_amount

        for df in [
            daily,
            monthly,
            products,
            categories,
            segments,
            cities
        ]:

            assert total(
                df, "sales_revenue"
            ) == revenue

        assert total(
            customers, "monetary"
        ) == revenue

        for df in [daily, monthly, products, categories]:

            assert total(
                df, "total_orders"
            ) == order_count

        assert customers.count() == customer_count

        assert total(
            segments, "customer_count"
        ) == customer_count

        assert total(
            cities, "total_customers"
        ) == customer_count

        for df in [
            methods,
            statuses,
            monthly_payments
        ]:

            assert total(
                df, "successful_amount"
            ) == successful_amount

        assert total(
            methods, "total_transactions"
        ) == payment_count

        assert total(
            statuses, "transaction_count"
        ) == payment_count

        assert total(
            monthly_payments, "total_transactions"
        ) == payment_count

        if batch_id == "batch_001":

            assert revenue == Decimal(
                "1696144703.00"
            )

            assert successful_amount == Decimal(
                "1765848570.00"
            )

        print("\n========== GOLD PRE-WRITE VALIDATION ==========")

        print("Revenue Reconciliation: PASSED")

        print("Payment Reconciliation: PASSED")

        print("Customer Coverage: PASSED")

        results = []

        print("\n========== GOLD DATASET STORAGE ==========")

        for name, df in datasets.items():

            path = gold_path(name, batch_id)

            count = validate_keys(df, name)

            if batch_id == "batch_001":

                assert count == EXPECTED_BATCH_001[name]

            metric_columns = [

                column for column in [

                    "sales_revenue",
                    "monetary",
                    "successful_amount",
                    "total_attempted_amount",
                    "total_orders",
                    "qualified_sales",
                    "frequency",
                    "total_transactions",
                    "transaction_count",
                    "customer_count",
                    "total_customers",
                    "units_sold"

                ] if column in df.columns
            ]

            totals = {
                column: str(total(df, column))
                for column in metric_columns
            }

            (
                df.coalesce(1)
                .write
                .mode("overwrite")
                .option("compression", "snappy")
                .parquet(path)
            )

            restored = spark.read.parquet(path)

            assert validate_keys(
                restored, name
            ) == count

            for column, expected in totals.items():

                assert Decimal(
                    str(total(restored, column))
                ) == Decimal(expected)

            results.append({
                "dataset": name,
                "records": count,
                "path": path,
                "primary_key": KEYS[name],
                "totals": totals,
                "readback_validation": "PASSED"
            })

            print(
                f"{name:28} | "
                f"rows={count:5} | "
                f"READ-BACK PASSED"
            )

            df.unpersist()

        total_rows = sum(
            item["records"] for item in results
        )

        if batch_id == "batch_001":

            assert total_rows == 5450

        gold_manifest = {
            "batch_id": batch_id,
            "status": "SUCCESS",
            "started_at": started_at,
            "completed_at": utc_now(),
            "source_silver_manifest": silver_manifest,
            "storage_format": "parquet",
            "compression": "snappy",
            "total_datasets": len(results),
            "total_output_rows": total_rows,
            "sales_revenue": str(revenue),
            "successful_payment_amount": str(
                successful_amount
            ),
            "datasets": results
        }

        write_json(
            s3,
            commit_key,
            gold_manifest
        )

        print("\n========== GOLD PIPELINE SUMMARY ==========")

        print("Batch ID:", batch_id)

        print("Datasets Written:", len(results))

        print("Total Gold Rows:", total_rows)

        print("Verified Sales Revenue:", revenue)

        print(
            "Successful Payment Amount:",
            successful_amount
        )

        print("Storage Format: PARQUET")

        print("Compression: SNAPPY")

        print("Read-back Validation: PASSED")

        print("Commit Manifest:", commit_key)

        print("GOLD PIPELINE STATUS: SUCCESS")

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
