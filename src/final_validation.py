
from decimal import Decimal
from time import perf_counter

import boto3

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from bronze_reader import BUCKET, REGION
from silver_pipeline import read_json
from silver_reader import read_silver


def main():

    spark = (
        SparkSession.builder
        .appName("RetailFinalValidation")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    s3 = boto3.client(
        "s3",
        region_name=REGION
    )

    try:

        print("\n========== MULTI-BATCH VALIDATION ==========")

        total_raw = 0
        total_valid = 0
        total_rejected = 0
        total_revenue = Decimal("0")

        batches = {}

        for batch in ["batch_001", "batch_002"]:

            bronze = read_json(
                s3,
                f"metadata/ingestion/{batch}.json"
            )

            silver = read_json(
                s3,
                f"metadata/silver/{batch}.json"
            )

            gold = read_json(
                s3,
                f"metadata/gold/{batch}.json"
            )

            assert all(
                m["status"] == "SUCCESS"
                for m in [bronze, silver, gold]
            )

            raw = bronze["total_records"]

            valid = silver["total_valid_records"]

            rejected = silver["total_rejected_records"]

            revenue = Decimal(
                gold["sales_revenue"]
            )

            assert raw == valid + rejected

            assert gold["total_datasets"] == 11

            total_raw += raw
            total_valid += valid
            total_rejected += rejected
            total_revenue += revenue

            print(f"\nBatch: {batch}")
            print("Raw Records:", raw)
            print("Silver Records:", valid)
            print("Quarantine Records:", rejected)
            print("Gold Datasets:", gold["total_datasets"])
            print("Sales Revenue:", revenue)
            print("Manifest Validation: PASSED")

            batches[batch], _ = read_silver(
                spark, batch
            )

        print("\n========== CROSS-BATCH KEY VALIDATION ==========")

        for dataset, key in [
            ("orders", "order_id"),
            ("payments", "payment_id")
        ]:

            first = batches["batch_001"][dataset]

            second = batches["batch_002"][dataset]

            overlap = (
                first.select(key)
                .join(
                    second.select(key),
                    key,
                    "inner"
                )
                .count()
            )

            assert overlap == 0

            print(
                f"{dataset} overlapping IDs: {overlap}"
            )

        print("Cross-Batch Key Validation: PASSED")

        print("\n========== PARTITION PRUNING ==========")

        path = (
            f"s3a://{BUCKET}/silver/orders/"
            "batch_id=batch_001/"
        )

        orders = spark.read.parquet(path)

        january = orders.filter(
            (F.col("order_year") == 2026)
            & (F.col("order_month") == 1)
        )

        print("January Query Execution Plan:")

        january.explain(mode="formatted")

        start = perf_counter()

        all_count = orders.count()

        full_time = perf_counter() - start

        start = perf_counter()

        january_count = january.count()

        filtered_time = perf_counter() - start

        assert all_count == 48700

        assert january_count == 8292

        print("\n========== PARTITION QUERY RESULTS ==========")

        print("Full Dataset Rows:", all_count)

        print("January Rows:", january_count)

        print(
            "Full Count Time:",
            round(full_time, 3),
            "seconds"
        )

        print(
            "Filtered Count Time:",
            round(filtered_time, 3),
            "seconds"
        )

        print(
            "Rows Excluded By Filter:",
            all_count - january_count
        )

        print("Partition Query Validation: PASSED")

        print("\n========== FINAL PROJECT SUMMARY ==========")

        assert total_raw == 116250

        assert total_valid == 112509

        assert total_rejected == 3741

        assert total_raw == (
            total_valid + total_rejected
        )

        print("Committed Batches: 2")

        print("Total Raw Records:", total_raw)

        print("Total Silver Records:", total_valid)

        print("Total Quarantine Records:", total_rejected)

        print(
            "Data Retention:",
            f"{total_valid / total_raw * 100:.2f}%"
        )

        print("Combined Sales Revenue:", total_revenue)

        print("Cross-Batch Reconciliation: PASSED")

        print("All Assertions: PASSED")

        print("FINAL PROJECT VALIDATION: SUCCESS")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
