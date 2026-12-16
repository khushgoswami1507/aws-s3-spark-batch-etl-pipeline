
import re
import json

import boto3

from bronze_reader import (
    CONFIG,
    BUCKET,
    REGION
)


EXPECTED_DATASETS = {
    "customers",
    "products",
    "orders",
    "payments"
}


def load_silver_manifest(batch_id):

    if not re.fullmatch(r"batch_\d+", batch_id):
        raise ValueError("Invalid batch ID")

    s3 = boto3.client(
        "s3",
        region_name=REGION
    )

    key = (
        f"{CONFIG['paths']['metadata']}/"
        f"silver/{batch_id}.json"
    )

    response = s3.get_object(
        Bucket=BUCKET,
        Key=key
    )

    body = response["Body"]

    try:
        manifest = json.loads(body.read())
    finally:
        body.close()

    if manifest["status"] != "SUCCESS":
        raise ValueError(
            "Silver batch is not committed"
        )

    if manifest["batch_id"] != batch_id:
        raise ValueError("Batch ID mismatch")

    datasets = manifest["datasets"]

    if (
        len(datasets) != len(EXPECTED_DATASETS)
        or {
            d["dataset"] for d in datasets
        } != EXPECTED_DATASETS
    ):
        raise ValueError(
            "Incomplete Silver datasets"
        )

    for item in datasets:

        name = item["dataset"]

        expected_path = (
            f"s3a://{BUCKET}/"
            f"{CONFIG['paths']['silver']}/"
            f"{name}/batch_id={batch_id}/"
        )

        if item["silver_path"] != expected_path:
            raise ValueError(
                f"Unexpected Silver path: {name}"
            )

        if item["readback_validation"] != "PASSED":
            raise ValueError(
                f"Unverified dataset: {name}"
            )

    return manifest


def read_silver(spark, batch_id):

    manifest = load_silver_manifest(
        batch_id
    )

    dataframes = {}

    for item in manifest["datasets"]:

        name = item["dataset"]

        df = spark.read.parquet(
            item["silver_path"]
        )

        actual_count = df.count()

        expected_count = item["valid_records"]

        if actual_count != expected_count:

            raise ValueError(
                f"{name}: expected "
                f"{expected_count}, "
                f"found {actual_count}"
            )

        dataframes[name] = df

        print(
            f"Silver dataset verified: "
            f"{name} | records={actual_count}"
        )

    return dataframes, manifest
