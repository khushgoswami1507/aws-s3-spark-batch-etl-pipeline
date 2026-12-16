# AWS S3 + Apache Spark Batch ETL Pipeline

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-4.0.0-E25A1C?logo=apachespark&logoColor=white)
![AWS](https://img.shields.io/badge/AWS-Cloud-FF9900?logo=amazonwebservices)
![Amazon S3](https://img.shields.io/badge/Amazon%20S3-Data%20Lake-569A31?logo=amazons3)
![Parquet](https://img.shields.io/badge/Apache-Parquet-blue)
![Validation](https://img.shields.io/badge/Validation-Passed-success)

## Project Overview

An end-to-end cloud-based batch data engineering pipeline built using Amazon EC2, Amazon S3, Apache Spark, PySpark, Spark SQL and Python.

The project implements a Medallion Architecture to ingest, validate, transform and analyze synthetic retail e-commerce data. It demonstrates data quality management, batch-level incremental processing, idempotency, financial reconciliation and analytical data modeling.

## Verified Project Results

| Metric | Result |
|---|---:|
| Committed batches | 2 |
| Total raw records processed | 116,250 |
| Valid Silver records | 112,509 |
| Quarantined records | 3,741 |
| Data retention | 96.78% |
| Gold analytical datasets per batch | 11 |
| Combined qualified sales revenue | INR 1,785,508,942 |
| End-to-end idempotent rerun | 93 seconds |
| Cross-batch reconciliation | PASSED |
| Final validation | SUCCESS |

All financial figures are generated from synthetic retail data. Record totals include repeated dimension snapshots across batches and do not represent globally unique entities.

## Architecture

```mermaid
flowchart TD
    A[Orders CSV] --> E[Python Bronze Ingestion]
    B[Customers JSON] --> E
    C[Products CSV] --> E
    D[Payments JSON] --> E

    E --> F[(Amazon S3 Bronze)]
    E --> M[(Commit Metadata)]

    F --> G[Apache Spark ETL on EC2]

    G --> H[(Silver Parquet)]
    G --> I[(Quarantine)]
    G --> M

    H --> J[Spark SQL Analytical Fact]
    J --> K[Sales Product Customer Payment Analytics]

    K --> L[(Amazon S3 Gold)]
    K --> M

    N[IAM Instance Role] -.-> E
    N -.-> G
    N -.-> K

    O[Batch Orchestration] -.-> E
    O -.-> G
    O -.-> K

    style F fill:#92400e,color:#ffffff
    style H fill:#64748b,color:#ffffff
    style I fill:#991b1b,color:#ffffff
    style L fill:#ca8a04,color:#ffffff
    style M fill:#166534,color:#ffffff
```

## Technology Stack

| Technology | Purpose |
|---|---|
| Amazon EC2 | Compute infrastructure |
| Amazon S3 | Object storage and data lake |
| AWS IAM | Instance-role authentication |
| AWS CLI | Cloud storage operations |
| Apache Spark 4.0.0 | Data processing engine |
| PySpark | DataFrame transformations |
| Spark SQL | Analytical queries |
| Hadoop S3A | Spark-to-S3 connectivity |
| Python 3.12 | Ingestion and orchestration |
| Java 17 | Spark runtime |
| Boto3 | AWS SDK integration |
| Apache Parquet | Columnar storage |
| Snappy | Data compression |
| Faker | Synthetic dataset generation |
| Bash | Pipeline orchestration |
| Git and GitHub | Version control |

## Data Sources

- Orders: order IDs, customer IDs, product IDs, quantities, prices, dates and statuses.
- Customers: customer attributes, registration dates and source segments.
- Products: product attributes, categories, brands, prices and stock.
- Payments: payment IDs, order references, methods, statuses, amounts and timestamps.

The first batch intentionally includes duplicates, missing values, invalid dates, negative quantities, orphan foreign keys and payment amount inconsistencies.

## Medallion Architecture

### Bronze Layer

- Raw CSV and newline-delimited JSON ingestion.
- SHA-256 checksum verification.
- Batch-specific object paths.
- Record count validation.
- Conditional object creation.
- Commit manifests.
- Duplicate batch detection.

### Silver Layer

- Explicit schemas and safe type casting.
- Null and missing-value handling.
- Deterministic primary-key deduplication.
- Foreign-key validation.
- Order and payment integrity checks.
- Broadcast joins for small dimensions.
- Quarantine records with rejection reasons.
- Year and month partitioning.
- Snappy-compressed Parquet storage.
- Read-back validation.

### Gold Layer

The analytical order fact combines cleaned orders with valid payment information while preserving one row per order.

Qualified sales revenue includes delivered or shipped orders with successful valid payments. This is an operational sales metric, not audited accounting revenue.

| Dataset | Analytical purpose |
|---|---|
| daily_sales | Daily sales and rolling averages |
| monthly_sales | Monthly revenue and growth |
| product_performance | Product-level revenue and rankings |
| category_performance | Category contribution |
| top_category_products | Top five products per category |
| customer_analytics | RFM customer scoring |
| customer_segments | Customer segmentation |
| city_analytics | Geographic sales performance |
| payment_analytics | Payment method reliability |
| payment_status_analytics | Payment status distribution |
| monthly_payment_analytics | Monthly payment performance |

## Batch 001 Results

| Metric | Result |
|---|---:|
| Raw records | 106,050 |
| Silver records | 102,309 |
| Quarantined records | 3,741 |
| Valid orders | 48,700 |
| Valid payments | 48,409 |
| Qualified sales | 41,161 |
| Sales revenue | INR 1,696,144,703 |
| Successful payment amount | INR 1,765,848,570 |
| Average order value | INR 41,207.57 |
| Payment coverage | 99.40% |
| Payment success rate | 88.47% |
| Gold output rows | 5,450 |

## Monthly Sales Performance

| Month | Orders | Qualified Sales | Revenue (INR) | MoM Growth |
|---|---:|---:|---:|---:|
| January | 8,292 | 6,963 | 288,585,545 | N/A |
| February | 7,538 | 6,388 | 263,494,475 | -8.69% |
| March | 8,210 | 6,958 | 278,994,732 | +5.88% |
| April | 8,057 | 6,787 | 283,309,005 | +1.55% |
| May | 8,440 | 7,143 | 296,883,115 | +4.79% |
| June | 8,163 | 6,922 | 284,877,831 | -4.04% |

## Incremental Batch Processing

A second batch introduces 2,500 new orders, 2,500 new payments and refreshed customer and product dimension snapshots.

| Batch | Raw Records | Silver Records | Quarantine |
|---|---:|---:|---:|
| batch_001 | 106,050 | 102,309 | 3,741 |
| batch_002 | 10,200 | 10,200 | 0 |
| Total | 116,250 | 112,509 | 3,741 |

Each batch is processed independently using batch-specific storage paths and commit manifests.

Cross-batch validation confirms that order IDs and payment IDs do not overlap.

Repeated execution of an already committed batch verifies existing outputs and skips rewriting the data.

## Spark Optimization Techniques

- Broadcast hash joins for small dimension tables.
- Partition pruning using year and month filters.
- Explicit schemas instead of schema inference.
- DataFrame caching for reused transformations.
- Adaptive Query Execution.
- Columnar Parquet storage.
- Snappy compression.
- Controlled output file counts.
- Deterministic window-based deduplication.

The January partition contains 8,292 of the 48,700 valid orders, allowing the partition filter to exclude approximately 82.97% of rows from the eligible dataset.

This is a partition-filtering result, not a claimed runtime speedup.

## Advanced Spark SQL

The Gold layer implements:

- Common Table Expressions.
- Conditional aggregation.
- Cumulative revenue.
- Seven-day rolling averages.
- Month-over-month growth using LAG.
- RANK, DENSE_RANK and ROW_NUMBER.
- NTILE-based RFM customer segmentation.
- Top-N products per category.
- Calendar-based daily aggregation.
- Financial reconciliation.

## Data Quality and Reliability

The pipeline validates:

- Source record counts.
- File checksums.
- Primary-key uniqueness.
- Foreign-key relationships.
- Order and payment amounts.
- Raw-to-Silver record reconciliation.
- Analytical revenue reconciliation.
- Payment transaction reconciliation.
- Parquet read-back counts, keys and selected aggregate totals.
- Cross-batch transaction key uniqueness.

A batch is marked successful only after the corresponding stage completes its validation checks.

## Repository Structure

```text
aws-s3-spark-batch-etl-pipeline/
├── config/
│   ├── pipeline_config.json
│   └── spark-defaults.conf
├── scripts/
│   ├── generate_datasets.py
│   ├── generate_incremental_batch.py
│   └── run_pipeline.sh
├── src/
│   ├── bronze_ingestion.py
│   ├── bronze_reader.py
│   ├── schemas.py
│   ├── data_profiling.py
│   ├── transform_utils.py
│   ├── silver_master_data.py
│   ├── silver_orders.py
│   ├── silver_payments.py
│   ├── silver_pipeline.py
│   ├── silver_reader.py
│   ├── gold_fact.py
│   ├── gold_sales.py
│   ├── gold_products.py
│   ├── gold_customers.py
│   ├── gold_payments.py
│   ├── gold_pipeline.py
│   ├── final_validation.py
│   └── validation scripts
├── tests/
├── screenshots/
├── requirements.txt
├── .gitignore
└── README.md
```

## Setup and Execution

### Prerequisites

- Python 3.12
- Java 17
- Amazon S3 bucket
- AWS permissions for the configured bucket
- EC2 instance role or equivalent supported authentication
- AWS CLI

Clone the repository:

```bash
git clone https://github.com/khushgoswami1507/aws-s3-spark-batch-etl-pipeline.git

cd aws-s3-spark-batch-etl-pipeline

python3 -m venv .venv

source .venv/bin/activate

pip install -r requirements.txt
```

Update the bucket and region in `config/pipeline_config.json` and `config/spark-defaults.conf`. Also update the bucket and region constants in `scripts/generate_incremental_batch.py` for your environment.

### Generate and Process Batch 001

```bash
python scripts/generate_datasets.py

bash scripts/run_pipeline.sh batch_001
```

### Generate and Process Batch 002

```bash
python scripts/generate_incremental_batch.py

bash scripts/run_pipeline.sh batch_002
```

The incremental generator preserves the original local batch in an ignored backup directory and replaces the active raw input files with batch 002.

### Verify Idempotency

```bash
bash scripts/run_pipeline.sh batch_002
```

Expected status for an already committed and verified batch:

```text
INGESTION STATUS: SKIPPED
SILVER PIPELINE STATUS: SKIPPED
GOLD PIPELINE STATUS: SKIPPED
END-TO-END PIPELINE: SUCCESS
```

### Final Validation

```bash
spark-submit \
  --properties-file config/spark-defaults.conf \
  src/final_validation.py
```

## Execution Evidence

### AWS Infrastructure

![EC2 Infrastructure](screenshots/01_ec2_infrastructure.png)

### Bronze Ingestion

![Bronze Ingestion](screenshots/13_bronze_ingestion_success.png)

### Data Quality Profiling

![Order Quality Profiling](screenshots/19_order_quality_profiling.png)

### Silver Pipeline

![Silver Pipeline](screenshots/43_silver_pipeline_success.png)

### Broadcast Join Optimization

![Broadcast Join](screenshots/31_broadcast_join_execution_plan.png)

### Business KPIs

![Business KPIs](screenshots/54_business_kpi_summary.png)

### Monthly Revenue Analytics

![Monthly Revenue](screenshots/60_monthly_sales_growth.png)

### Customer RFM Segmentation

![RFM Segmentation](screenshots/68_customer_segment_distribution.png)

### Gold Pipeline

![Gold Pipeline](screenshots/78_gold_pipeline_success.png)

### Incremental Processing

![Incremental Processing](screenshots/83_incremental_pipeline_success.png)

### End-to-End Idempotency

![Idempotency](screenshots/86_end_to_end_idempotency.png)

### Partition Pruning

![Partition Pruning](screenshots/88_spark_partition_pruning.png)

### Final Validation

![Final Validation](screenshots/89_final_project_validation.png)

Additional implementation evidence is available in the screenshots directory.

## Security

- IAM instance-role authentication.
- No hardcoded AWS access keys.
- Credentials and private keys excluded from version control.
- Local datasets, logs and virtual environments excluded from Git.
- AWS Academy Learner Lab instance profile used for this implementation.

## Scope and Limitations

- Synthetic retail dataset.
- Spark runs in local mode on a single EC2 instance, not a multi-node cluster.
- Incremental processing is batch-level rather than CDC or transactional upserts.
- Customer and product dimensions are batch snapshots.
- RFM scores and rankings are batch-specific.
- Commit manifests support sequential execution; concurrent writer locking is not implemented.
- Read-back checks do not constitute full row-by-row equality verification.
- The project uses Parquet rather than a transactional table format.

## Future Enhancements

- Apache Airflow orchestration.
- Amazon EMR or AWS Glue execution.
- Apache Iceberg or Delta Lake.
- CDC and record-level incremental updates.
- Automated data quality monitoring.
- CI/CD and infrastructure as code.
- BI dashboard integration.

## Author

**Khush Puri Goswami**

Data Engineering | Big Data | Apache Spark | Cloud Data Pipelines

GitHub: https://github.com/khushgoswami1507
