#!/bin/bash

# Backfill rpay_ops.fact_trc_ps_fin_rpt → rpay_ops.fact_trc_ps_fin_rpt_iceberg
# Range: 2019-01 to 2026-07, processed in 6-month batches.
# Stops on first failure — re-run from the failing batch.

FAILED_LOG="<target_tb>.log"
> "$FAILED_LOG"

BATCHES=(
    "2019-01 2019-06"
    "2019-07 2019-12"
    "2020-01 2020-06"
    "2020-07 2020-12"
    "2021-01 2021-06"
    "2021-07 2021-12"
    "2022-01 2022-06"
    "2022-07 2022-12"
    "2023-01 2023-06"
    "2023-07 2023-12"
    "2024-01 2024-06"
    "2024-07 2024-12"
    "2025-01 2025-06"
    "2025-07 2025-12"
    "2026-01 2026-06"
    "2026-07 2026-07"
)

for batch in "${BATCHES[@]}"; do
    batch_start=$(echo "$batch" | awk '{print $1}')
    batch_end=$(echo "$batch"   | awk '{print $2}')

    echo "======== Starting backfill batch: $batch_start → $batch_end ==========="

    spark-sql \
        --deploy-mode client \
        --conf spark.sql.sources.partitionOverwriteMode=dynamic \
        --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
        --conf spark.sql.adaptive.enabled=true \
        --conf spark.sql.adaptive.coalescePartitions.enabled=true \
        --conf spark.dynamicAllocation.enabled=true \
        --conf spark.dynamicAllocation.maxExecutors=50 \
        --conf spark.shuffle.service.enabled=true \
        --conf spark.driver.memory=4g \
        --conf spark.executor.cores=2 \
        --conf spark.executor.memory=8g \
        --conf spark.executor.memoryOverhead=2g \
        --conf spark.app.name=<target_tb>_backfill_${batch_start}_${batch_end} \
        -e "
            INSERT OVERWRITE <target_tb>
            SELECT * FROM <source_tb>
            WHERE month_key BETWEEN '${batch_start}' AND '${batch_end}';
        "

    ec=$?
    if [[ $ec -ne 0 ]]; then
        echo "FAILED: batch $batch_start → $batch_end (exit code $ec)" | tee -a "$FAILED_LOG"
        echo "===== Stopping — fix the failed batch before continuing ====="
        exit 1
    fi

    echo "======== Completed backfill batch: $batch_start → $batch_end ==========="
done

echo ""
echo "===== All batches for <target_tb> completed successfully ====="
