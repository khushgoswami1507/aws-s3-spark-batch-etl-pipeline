
import json
import re

from pathlib import Path

import boto3

from schemas import SCHEMAS


BASE_DIR = Path(__file__).resolve().parents[1]

CONFIG_PATH = (
    BASE_DIR / "config" / "pipeline_config.json"
)

with CONFIG_PATH.open(encoding="utf-8") as file:
    CONFIG = json.load(file)


BUCKET = CONFIG["aws"]["bucket"]
REGION = CONFIG["aws"]["region"]
METADATA = CONFIG["paths"]["metadata"]


def load_ingestion_manifest(batch_id):

    if not re.fullmatch(r"batch_\d+", batch_id):
        raise ValueError("Invalid batch ID")

    s3 = boto3.client(
        "s3",
        region_name=REGION
    )

    key = f"{METADATA}/ingestion/{batch_id}.json"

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
            "Bronze batch is not committed"
        )

    if manifest["batch_id"] != batch_id:
        raise ValueError("Batch ID mismatch")

    if manifest["bucket"] != BUCKET:
        raise ValueError("Bucket mismatch")

    datasets = [
        file["dataset"]
        for file in manifest["files"]
    ]

    if (
        len(datasets) != len(SCHEMAS)
        or set(datasets) != set(SCHEMAS)
    ):
        raise ValueError(
            "Missing or duplicate datasets"
        )

    return manifest


def read_bronze(spark, batch_id):

    manifest = load_ingestion_manifest(batch_id)

    dataframes = {}

    for file in manifest["files"]:

        dataset = file["dataset"]

        path = (
            f"s3a://{BUCKET}/{file['s3_key']}"
        )

        print(f"Reading {dataset}: {path}")

        reader = spark.read.schema(
            SCHEMAS[dataset]
        )

        if file["filename"].endswith(".csv"):

            df = (
                reader
                .option("header", "true")
                .option("enforceSchema", "false")
                .option("mode", "FAILFAST")
                .csv(path)
            )

        elif file["filename"].endswith(".json"):

            df = (
                reader
                .option("multiLine", "false")
                .option("mode", "FAILFAST")
                .json(path)
            )

        else:

            raise ValueError(
                "Unsupported file format"
            )

        dataframes[dataset] = df

    return dataframes, manifest
