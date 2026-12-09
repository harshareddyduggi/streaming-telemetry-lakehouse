# Spark & Delta Lake Performance Tuning Notes

### 1. Resolving Small-File Bloat in Micro-Batch Streaming
* **Symptom:** A 1-minute streaming trigger across 24 Kafka partitions produces `24 * 60 * 24 = 34,560` small files per day, causing metadata overhead and slow query planning.
* **Fix:** Enabled `spark.databricks.delta.optimizeWrite.enabled = true` to coalesce partitions prior to commit, paired with a daily `OPTIMIZE ... ZORDER BY (device_id, event_date)` maintenance job.
* **Result:** Reduced file count by >90% and improved downstream analytical scan latency by ~35%.

### 2. Mitigating Data Skew During Stream-to-Dimension Joins
* **Symptom:** High-volume devices ("hot keys") caused single-task stragglers during shuffle joins.
* **Fix:** Enabled Spark 3+ Adaptive Query Execution (`spark.sql.adaptive.skewJoin.enabled = true`) and applied `F.broadcast()` hints for dimension tables under 100 MB.
