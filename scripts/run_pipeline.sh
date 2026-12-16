
#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/.."

source .venv/bin/activate

BATCH_ID="${1:?Usage: run_pipeline.sh batch_002}"

mkdir -p logs

echo "========================================"
echo "RETAIL DATA LAKE ETL PIPELINE"
echo "Batch: $BATCH_ID"
echo "========================================"

START=$(date +%s)

echo "[1/3] BRONZE INGESTION"

python src/bronze_ingestion.py \
    --batch-id "$BATCH_ID" \
    2>&1 | tee "logs/bronze_${BATCH_ID}.log"

echo "[2/3] SILVER TRANSFORMATION"

spark-submit \
    --properties-file config/spark-defaults.conf \
    src/silver_pipeline.py \
    --batch-id "$BATCH_ID" \
    2>&1 | tee "logs/silver_${BATCH_ID}.log"

echo "[3/3] GOLD ANALYTICS"

spark-submit \
    --properties-file config/spark-defaults.conf \
    src/gold_pipeline.py \
    --batch-id "$BATCH_ID" \
    2>&1 | tee "logs/gold_${BATCH_ID}.log"

END=$(date +%s)

echo "========== END-TO-END SUMMARY =========="
echo "Batch ID: $BATCH_ID"
echo "Bronze: COMPLETED"
echo "Silver: COMPLETED"
echo "Gold: COMPLETED"
echo "Execution Time: $((END - START)) seconds"
echo "END-TO-END PIPELINE: SUCCESS"
