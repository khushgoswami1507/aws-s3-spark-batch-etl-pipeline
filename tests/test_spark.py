from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum

spark = (
    SparkSession.builder
    .appName("SparkEnvironmentTest")
    .master("local[2]")
    .config("spark.driver.memory", "1g")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("\n========== SPARK CONFIGURATION ==========")

print("Spark Version:", spark.version)

print("Spark Master:", spark.sparkContext.master)

print(
    "Hadoop Version:",
    spark.sparkContext._jvm.org.apache.hadoop.util.VersionInfo.getVersion()
)

print(
    "Default Parallelism:",
    spark.sparkContext.defaultParallelism
)

data = [
    (101, "Laptop", 2, 45000),
    (102, "Mobile", 3, 25000),
    (103, "Laptop", 1, 45000),
    (104, "Mouse", 5, 500),
    (105, "Mobile", 2, 25000)
]

columns = [
    "order_id",
    "product",
    "quantity",
    "price"
]

df = spark.createDataFrame(data, columns)

print("\n========== INPUT DATA ==========")

df.show()

print("\n========== SCHEMA ==========")

df.printSchema()

result = df.withColumn(
    "total_amount",
    col("quantity") * col("price")
)

print("\n========== TRANSFORMED DATA ==========")

result.show()

print("\n========== PRODUCT ANALYTICS ==========")

analytics = result.groupBy("product").agg(
    spark_sum("total_amount").alias("total_revenue")
)

analytics.show()

print("\n========== VALIDATION ==========")

total_revenue = result.agg(
    spark_sum("total_amount")
).first()[0]

assert result.count() == 5

assert total_revenue == 262500

print("Total Records:", result.count())

print("Total Revenue:", total_revenue)

print("All smoke tests passed successfully!")

spark.stop()
