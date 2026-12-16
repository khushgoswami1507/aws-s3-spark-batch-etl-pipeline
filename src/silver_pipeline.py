
import argparse
import json

from datetime import datetime, timezone

import boto3

from botocore.exceptions import ClientError

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from bronze_reader import (
    read_bronze,
    load_ingestion_manifest,
    CONFIG,
    BUCKET,
    REGION
)

from silver_master_data import (
    clean_customers,
    clean_products
)

from silver_orders import (
    clean_orders,
    enrich_orders
)

from silver_payments import clean_payments


SILVER = CONFIG["paths"]["silver"]
QUARANTINE = CONFIG["paths"]["quarantine"]
METADATA = CONFIG["paths"]["metadata"]


PRIMARY_KEYS = {
    "customers": "customer_id",
    "products": "product_id",
    "orders": "order_id",
    "payments": "payment_id"
}


PARTITIONS = {
    "customers": [],
    "products": [],
    "orders": ["order_year", "order_month"],
    "payments": ["payment_year", "payment_month"]
}


def utc_now():

    return datetime.now(
        timezone.utc
    ).isoformat()


def read_json(s3, key):

    try:

        response = s3.get_object(
            Bucket=BUCKET,
            Key=key
        )

    except ClientError as error:

        code = error.response["Error"]["Code"]

        if code in ("NoSuchKey", "404", "NotFound"):
            return None

        raise

    body = response["Body"]

    try:
        return json.loads(body.read())
    finally:
        body.close()


def write_json(s3, key, payload):

    s3.put_object(

        Bucket=BUCKET,

        Key=key,

        Body=json.dumps(
            payload,
            indent=2
        ).encode("utf-8"),

        ContentType="application/json",

        IfNoneMatch="*"
    )


def dataset_path(layer, dataset, batch_id):

    return (
        f"s3a://{BUCKET}/{layer}/"
        f"{dataset}/batch_id={batch_id}/"
    )


def write_parquet(df, path, partitions=None):

    partitions = partitions or []

    if partitions:

        # Group records by partition columns
        # to reduce unnecessary small files.
        df = df.repartition(
            4,
            *partitions
        )

    else:

        df = df.coalesce(1)

    writer = (
        df.write
        .mode("overwrite")
        .option("compression", "snappy")
    )

    if partitions:

        writer = writer.partitionBy(
            *partitions
        )

    writer.parquet(path)


def verify_output(
    spark,
    path,
    expected_count,
    primary_key=None
):

    df = spark.read.parquet(path)

    actual_count = df.count()

    assert actual_count == expected_count, (
        f"Read-back count mismatch: {path}"
    )

    if primary_key:

        distinct_count = (
            df.select(primary_key)
            .distinct()
            .count()
        )

        null_keys = df.filter(
            F.col(primary_key).isNull()
        ).count()

        assert distinct_count == actual_count

        assert null_keys == 0

    return actual_count


def validate_existing_batch(
    spark,
    manifest,
    bronze_manifest,
    batch_id
):

    assert manifest["status"] == "SUCCESS"

    assert manifest["batch_id"] == batch_id

    assert manifest["source_files"] == (
        bronze_manifest["files"]
    )

    datasets = manifest["datasets"]

    assert len(datasets) == len(PRIMARY_KEYS)

    assert {
        item["dataset"] for item in datasets
    } == set(PRIMARY_KEYS)

    for item in datasets:

        name = item["dataset"]

        assert item["silver_path"] == dataset_path(
            SILVER, name, batch_id
        )

        assert item["quarantine_path"] == dataset_path(
            QUARANTINE, name, batch_id
        )

        verify_output(
            spark,
            item["silver_path"],
            item["valid_records"],
            PRIMARY_KEYS[name]
        )

        verify_output(
            spark,
            item["quarantine_path"],
            item["rejected_records"]
        )

        print(
            f"Existing output verified: {name}"
        )


def main(batch_id):

    spark = (
        SparkSession.builder
        .appName("RetailSilverETLPipeline")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    s3 = boto3.client(
        "s3",
        region_name=REGION
    )

    cached = []

    started_at = utc_now()

    def cache(df):

        df.cache()

        cached.append(df)

        return df

    try:

        bronze_manifest = (
            load_ingestion_manifest(batch_id)
        )

        commit_key = (
            f"{METADATA}/silver/{batch_id}.json"
        )

        existing = read_json(
            s3,
            commit_key
        )

        if existing is not None:

            print(
                "\nExisting Silver batch detected"
            )

            validate_existing_batch(
                spark,
                existing,
                bronze_manifest,
                batch_id
            )

            print("Batch ID:", batch_id)

            print(
                "SILVER PIPELINE STATUS: SKIPPED"
            )

            return

        raw, bronze_manifest = read_bronze(
            spark,
            batch_id
        )

        expected_counts = {
            file["dataset"]: file["records"]
            for file in bronze_manifest["files"]
        }

        # Stage 1: Master data

        customers, rejected_customers = (
            clean_customers(raw["customers"])
        )

        products, rejected_products = (
            clean_products(raw["products"])
        )

        customers = cache(customers)

        products = cache(products)

        # Stage 2: Orders

        orders, rejected_orders = clean_orders(
            raw["orders"],
            customers,
            products
        )

        orders = cache(orders)

        enriched_orders = enrich_orders(
            orders,
            customers,
            products
        )

        # Stage 3: Payments

        payments, rejected_payments = (
            clean_payments(
                raw["payments"],
                raw["orders"],
                orders
            )
        )

        datasets = {

            "customers": (
                customers,
                rejected_customers
            ),

            "products": (
                products,
                rejected_products
            ),

            "orders": (
                enriched_orders,
                rejected_orders
            ),

            "payments": (
                payments,
                rejected_payments
            )
        }

        results = []

        total_raw = 0
        total_valid = 0
        total_rejected = 0

        # Stage 4: Validate and write each dataset

        for name, (valid, rejected) in datasets.items():

            valid = cache(valid)

            rejected = cache(rejected)

            raw_count = raw[name].count()

            valid_count = valid.count()

            rejected_count = rejected.count()

            primary_key = PRIMARY_KEYS[name]

            distinct_count = (
                valid.select(primary_key)
                .distinct()
                .count()
            )

            assert raw_count == expected_counts[name]

            assert raw_count == (
                valid_count + rejected_count
            )

            assert distinct_count == valid_count

            assert valid.filter(
                F.col(primary_key).isNull()
            ).count() == 0

            print(
                f"\n========== {name.upper()} STORAGE =========="
            )

            print("Raw Records:", raw_count)

            print("Valid Records:", valid_count)

            print("Rejected Records:", rejected_count)

            print("Pre-write Reconciliation: PASSED")

            silver_path = dataset_path(
                SILVER,
                name,
                batch_id
            )

            quarantine_path = dataset_path(
                QUARANTINE,
                name,
                batch_id
            )

            print("Writing Silver:", silver_path)

            write_parquet(
                valid,
                silver_path,
                PARTITIONS[name]
            )

            print(
                "Writing Quarantine:",
                quarantine_path
            )

            write_parquet(
                rejected,
                quarantine_path
            )

            # Stage 5: Read-back verification

            silver_verified = verify_output(
                spark,
                silver_path,
                valid_count,
                primary_key
            )

            quarantine_verified = verify_output(
                spark,
                quarantine_path,
                rejected_count
            )

            print(
                "Silver Read-back Records:",
                silver_verified
            )

            print(
                "Quarantine Read-back Records:",
                quarantine_verified
            )

            print("Read-back Validation: PASSED")

            reason_rows = (

                rejected

                .select(
                    F.explode(
                        "rejection_reasons"
                    ).alias("reason")
                )

                .groupBy("reason")

                .count()

                .collect()
            )

            rejection_reasons = {

                row["reason"]: row["count"]

                for row in reason_rows
            }

            results.append({

                "dataset": name,

                "raw_records": raw_count,

                "valid_records": valid_count,

                "rejected_records": rejected_count,

                "silver_path": silver_path,

                "quarantine_path": quarantine_path,

                "partition_columns": PARTITIONS[name],

                "rejection_reasons": rejection_reasons,

                "readback_validation": "PASSED"
            })

            total_raw += raw_count

            total_valid += valid_count

            total_rejected += rejected_count

            rejected.unpersist()

            if name in ("orders", "payments"):
                valid.unpersist()

        # Stage 6: Global reconciliation

        assert total_raw == (
            total_valid + total_rejected
        )

        assert total_raw == (
            bronze_manifest["total_records"]
        )

        if batch_id == "batch_001":

            assert total_raw == 106050

            assert total_valid == 102309

            assert total_rejected == 3741

        manifest = {

            "batch_id": batch_id,

            "status": "SUCCESS",

            "started_at": started_at,

            "completed_at": utc_now(),

            "source_files": bronze_manifest["files"],

            "storage_format": "parquet",

            "compression": "snappy",

            "total_raw_records": total_raw,

            "total_valid_records": total_valid,

            "total_rejected_records": total_rejected,

            "data_retention_percentage": round(
                total_valid / total_raw * 100,
                4
            ) if total_raw else 0,

            "datasets": results
        }

        # Commit only after all validations pass

        write_json(
            s3,
            commit_key,
            manifest
        )

        print("\n========== SILVER PIPELINE SUMMARY ==========")

        print("Batch ID:", batch_id)

        print("Total Raw Records:", total_raw)

        print("Total Silver Records:", total_valid)

        print(
            "Total Quarantine Records:",
            total_rejected
        )

        print("Datasets Written:", len(results))

        print("Storage Format: PARQUET")

        print("Compression: SNAPPY")

        print("Global Reconciliation: PASSED")

        print("Read-back Validation: PASSED")

        print("Commit Manifest:", commit_key)

        print("SILVER PIPELINE STATUS: SUCCESS")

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

