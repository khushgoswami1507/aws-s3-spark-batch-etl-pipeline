
import argparse
import csv
import hashlib
import json
import logging
import re

from pathlib import Path
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError


BASE_DIR = Path(__file__).resolve().parents[1]

RAW_DIR = BASE_DIR / "data" / "raw"

CONFIG_PATH = (
    BASE_DIR / "config" / "pipeline_config.json"
)

LOG_DIR = BASE_DIR / "logs"
LOG_DIR.mkdir(exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(
            LOG_DIR / "bronze_ingestion.log"
        )
    ]
)

logger = logging.getLogger(__name__)


def load_json(path):
    with path.open(encoding="utf-8") as file:
        return json.load(file)


config = load_json(CONFIG_PATH)

BUCKET = config["aws"]["bucket"]
REGION = config["aws"]["region"]

BRONZE = config["paths"]["bronze"]
METADATA = config["paths"]["metadata"]

DATASETS = config["datasets"]

s3 = boto3.client("s3", region_name=REGION)


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def calculate_sha256(path):

    sha256 = hashlib.sha256()

    with path.open("rb") as file:
        for chunk in iter(
            lambda: file.read(1024 * 1024), b""
        ):
            sha256.update(chunk)

    return sha256.hexdigest()


def count_records(path):

    if path.suffix == ".csv":

        with path.open(
            encoding="utf-8", newline=""
        ) as file:

            reader = csv.reader(file)

            next(reader, None)

            return sum(1 for _ in reader)

    if path.suffix == ".json":

        with path.open(encoding="utf-8") as file:
            return sum(
                1 for line in file
                if line.strip()
            )

    raise ValueError(
        f"Unsupported file format: {path.suffix}"
    )


def object_exists(key):

    try:
        s3.head_object(
            Bucket=BUCKET,
            Key=key
        )

        return True

    except ClientError as error:

        code = error.response["Error"]["Code"]

        if code in ["404", "NoSuchKey", "NotFound"]:
            return False

        raise


def read_s3_json(key):

    response = s3.get_object(
        Bucket=BUCKET,
        Key=key
    )

    body = response["Body"]

    try:

        return json.loads(body.read())

    finally:

        body.close()


def write_s3_json(key, data):

    s3.put_object(
        Bucket=BUCKET,
        Key=key,
        Body=json.dumps(
            data, indent=4
        ).encode("utf-8"),
        ContentType="application/json",
        IfNoneMatch="*"
    )


def verify_remote_checksum(key, expected):

    response = s3.get_object(
        Bucket=BUCKET,
        Key=key
    )

    sha256 = hashlib.sha256()

    body = response["Body"]

    try:

        while True:

            chunk = body.read(1024 * 1024)

            if not chunk:
                break

            sha256.update(chunk)

    finally:

        body.close()

    actual = sha256.hexdigest()

    if actual != expected:

        raise ValueError(
            f"Checksum mismatch: {key}"
        )

    return True


def prepare_files(batch_id, generation_manifest):

    files = []

    expected_counts = generation_manifest[
        "generated_record_counts"
    ]

    for dataset, filename in DATASETS.items():

        path = RAW_DIR / filename

        if not path.is_file():
            raise FileNotFoundError(path)

        if path.stat().st_size == 0:
            raise ValueError(f"Empty file: {path}")

        records = count_records(path)

        if records != expected_counts[dataset]:

            raise ValueError(
                f"Record count mismatch: {dataset}. "
                f"Expected {expected_counts[dataset]}, "
                f"got {records}"
            )

        key = (
            f"{BRONZE}/{dataset}/"
            f"batch_id={batch_id}/{filename}"
        )

        files.append({
            "dataset": dataset,
            "filename": filename,
            "s3_key": key,
            "records": records,
            "size_bytes": path.stat().st_size,
            "sha256": calculate_sha256(path)
        })

    return files


def ingest_batch(batch_id):

    if not re.fullmatch(r"batch_\d+", batch_id):
        raise ValueError("Invalid batch ID")

    started_at = utc_now()

    generation_manifest = load_json(
        RAW_DIR / "generation_manifest.json"
    )

    if generation_manifest["batch_id"] != batch_id:
        raise ValueError(
            "Batch ID does not match generation manifest"
        )

    files = prepare_files(
        batch_id, generation_manifest
    )

    manifest_key = (
        f"{METADATA}/ingestion/{batch_id}.json"
    )

    generation_key = (
        f"{METADATA}/generation/{batch_id}.json"
    )

    logger.info("Starting batch: %s", batch_id)

    # Idempotency check

    if object_exists(manifest_key):

        existing = read_s3_json(manifest_key)

        if existing["files"] != files:
            raise ValueError(
                "Batch ID already exists with different data"
            )

        for file in files:
            verify_remote_checksum(
                file["s3_key"],
                file["sha256"]
            )

        if read_s3_json(generation_key) != generation_manifest:
            raise ValueError(
                "Generation manifest mismatch"
            )

        logger.info(
            "Batch already ingested and verified. "
            "Skipping duplicate ingestion."
        )

        print("INGESTION STATUS: SKIPPED")
        return

    # Upload and verify each raw file

    for file in files:

        path = RAW_DIR / file["filename"]
        key = file["s3_key"]

        if object_exists(key):

            verify_remote_checksum(
                key, file["sha256"]
            )

            logger.info(
                "Existing object verified: %s", key
            )

        else:

            logger.info(
                "Uploading %s | records=%s",
                file["filename"],
                file["records"]
            )

            content_type = (
                "text/csv"
                if path.suffix == ".csv"
                else "application/x-ndjson"
            )

            with path.open("rb") as body:

                s3.put_object(
                    Bucket=BUCKET,
                    Key=key,
                    Body=body,
                    ContentType=content_type,
                    Metadata={
                        "sha256": file["sha256"],
                        "batch-id": batch_id
                    },
                    IfNoneMatch="*"
                )

            verify_remote_checksum(
                key, file["sha256"]
            )

        logger.info(
            "SHA-256 verification PASSED: %s",
            file["filename"]
        )

    # Preserve generation metadata

    if object_exists(generation_key):

        existing_generation = read_s3_json(
            generation_key
        )

        if existing_generation != generation_manifest:
            raise ValueError(
                "Existing generation manifest differs"
            )

    else:

        write_s3_json(
            generation_key,
            generation_manifest
        )

    total_records = sum(
        file["records"] for file in files
    )

    total_bytes = sum(
        file["size_bytes"] for file in files
    )

    ingestion_manifest = {
        "batch_id": batch_id,
        "status": "SUCCESS",
        "started_at": started_at,
        "completed_at": utc_now(),
        "bucket": BUCKET,
        "total_files": len(files),
        "total_records": total_records,
        "total_bytes": total_bytes,
        "files": files
    }

    # Commit marker: written only after all files
    # have been uploaded and verified.

    write_s3_json(
        manifest_key,
        ingestion_manifest
    )

    print("\n========== INGESTION SUMMARY ==========")

    print("Batch ID:", batch_id)
    print("Total Files:", len(files))
    print("Total Records:", total_records)
    print("Total Bytes:", total_bytes)
    print("Checksum Validation: PASSED")
    print("Manifest:", manifest_key)
    print("INGESTION STATUS: SUCCESS")


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--batch-id",
        required=True
    )

    args = parser.parse_args()

    try:
        ingest_batch(args.batch_id)

    except Exception:

        logger.exception("Bronze ingestion failed")

        raise SystemExit(1)
