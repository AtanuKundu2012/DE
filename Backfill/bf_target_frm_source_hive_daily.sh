#!/bin/bash

# Backup <source_tb> → <target_tb>
# Range: 2023-01-01 to 2026-07-22, processed in 2-month batches.
# Batches are independent (pure SELECT *), run sequentially to avoid contention.

FAILED_LOG="failed_batches_<target_tb>.log"
> "$FAILED_LOG"

BATCHES=(
    "2023-01-01 2023-02-28"
    "2023-03-01 2023-04-30"
    "2023-05-01 2023-06-30"
    "2023-07-01 2023-08-31"
    "2023-09-01 2023-10-31"
    "2023-11-01 2023-12-31"
    "2024-01-01 2024-02-29"
    "2024-03-01 2024-04-30"
    "2024-05-01 2024-06-30"
    "2024-07-01 2024-08-31"
    "2024-09-01 2024-10-31"
    "2024-11-01 2024-12-31"
    "2025-01-01 2025-02-28"
    "2025-03-01 2025-04-30"
    "2025-05-01 2025-06-30"
    "2025-07-01 2025-08-31"
    "2025-09-01 2025-10-31"
    "2025-11-01 2025-12-31"
    "2026-01-01 2026-02-28"
    "2026-03-01 2026-04-30"
    "2026-05-01 2026-06-30"
    "2026-07-01 2026-07-22"
)

for batch in "${BATCHES[@]}"; do
    batch_start=$(echo "$batch" | awk '{print $1}')
    batch_end=$(echo "$batch"   | awk '{print $2}')

    echo "======== Starting backup batch: $batch_start → $batch_end ==========="

    spark-sql \
        --conf spark.hadoop.hive.exec.dynamic.partition=true \
        --conf spark.hadoop.hive.exec.dynamic.partition.mode=nonstrict \
        --conf spark.sql.sources.partitionOverwriteMode=DYNAMIC \
        --conf spark.sql.hive.convertMetastoreParquet=true \
        --conf spark.sql.adaptive.enabled=true \
        --conf spark.sql.adaptive.coalescePartitions.enabled=true \
        --conf spark.dynamicAllocation.enabled=true \
        --conf spark.dynamicAllocation.maxExecutors=50 \
        --conf spark.shuffle.service.enabled=true \
        --conf spark.driver.memory=4g \
        --conf spark.executor.cores=2 \
        --conf spark.executor.memory=8g \
        --conf spark.executor.memoryOverhead=2g \
        --conf hive.exec.dynamic.partition.mode=nonstrict \
        --conf spark.app.name=dim_sub_hist_backup_${batch_start}_${batch_end} \
        -e "
            INSERT OVERWRITE TABLE <target_tb> PARTITION (date_key)
            SELECT * FROM <source_tb>
            WHERE date_key BETWEEN '${batch_start}' AND '${batch_end}';
        "

    ec=$?
    if [[ $ec -ne 0 ]]; then
        echo "FAILED: batch $batch_start → $batch_end (exit code $ec)" | tee -a "$FAILED_LOG"
        echo "===== Stopping — fix the failed batch before continuing ====="
        exit 1
    fi

    echo "======== Completed backup batch: $batch_start → $batch_end ==========="
done

echo ""
echo "===== All backup batches completed successfully ====="
