from uuid import uuid4

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum

BUCKET = "khush-retail-spark-datalake"

TEST_PATH = (
    f"s3a://{BUCKET}/metadata/"
    f"spark_connectivity_test/{uuid4().hex}/"
)

spark = (
    SparkSession.builder
    .appName("SparkS3ConnectivityTest")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    print("\n========== SPARK S3 CONFIGURATION ==========")

    print("Spark Version:", spark.version)

    print(
        "Hadoop Version:",
        spark.sparkContext._jvm
        .org.apache.hadoop.util.VersionInfo.getVersion()
    )

    print("S3 Test Path:", TEST_PATH)

    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()

    print(
        "Credentials Provider:",
        hadoop_conf.get(
            "fs.s3a.aws.credentials.provider"
        )
    )

    data = [
        (101, "Laptop", 2, 45000),
        (102, "Mobile", 3, 25000),
        (103, "Mouse", 5, 500)
    ]

    columns = [
        "order_id",
        "product",
        "quantity",
        "price"
    ]

    df = spark.createDataFrame(data, columns)

    df = df.withColumn(
        "total_amount",
        col("quantity") * col("price")
    )

    print("\n========== SOURCE DATA ==========")

    df.show()

    print("\n========== WRITING PARQUET TO S3 ==========")

    df.write.mode("errorifexists").parquet(TEST_PATH)

    print("S3 Parquet write successful!")

    print("\n========== READING PARQUET FROM S3 ==========")

    result = spark.read.parquet(TEST_PATH)

    result.show()

    print("\n========== PARQUET SCHEMA ==========")

    result.printSchema()

    total_records = result.count()

    total_revenue = result.agg(
        spark_sum("total_amount")
    ).first()[0]

    assert total_records == 3
    assert total_revenue == 167500

    print("\n========== VALIDATION ==========")

    print("Records:", total_records)
    print("Revenue:", total_revenue)
    print("S3 Write Test: PASSED")
    print("S3 Read Test: PASSED")
    print("Data Integrity Test: PASSED")

    print("\nSpark S3 integration successful!")

finally:
    spark.stop()
