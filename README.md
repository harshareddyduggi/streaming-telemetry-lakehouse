# Streaming Telemetry & Event Lakehouse

A minutes-latency streaming and batch Medallion Lakehouse built with **Apache Kafka**, **Spark Structured Streaming**, and **Delta Lake**. Designed to ingest high-frequency telemetry and user interaction events, handle out-of-order arrivals via **watermarked deduplication**, enforce schema evolution, and mitigate the **small-file problem** through automated compaction.

## 🏗 Architecture

```mermaid
flowchart LR
    A[Telemetry & App Event Producer] --> B[(Apache Kafka<br/>Partitioned Topics)]
    B --> C[Spark Structured Streaming<br/>Bronze Raw Append]
    C --> D[Silver Stream Processor<br/>Watermark Dedup & Schema Enforcement]
    E[Batch Reference Loads] --> D
    D --> F[Gold Layer<br/>Delta MERGE & Windowed Metrics]
    F --> G[Delta OPTIMIZE & Z-ORDER<br/>Small-File Compaction]
```

## 🧠 Key Architectural Decisions  
1. **Stateful Watermarked Deduplication:** Network retries in high-volume event pipelines frequently produce duplicate or delayed events. The Silver stream uses `withWatermark("event_timestamp", "15 minutes")` paired with `dropDuplicates(["event_id"])` to bound state-store memory while guaranteeing exactly-once analytical semantics.
2. **Solving the Small-File Problem:** High-frequency micro-batches generate thousands of tiny Parquet files that degrade read performance. This architecture pairs `spark.databricks.delta.optimizeWrite.enabled` with scheduled `OPTIMIZE ... ZORDER BY (device_id, event_date)` maintenance.
3. **Adaptive Query Execution (AQE) & Skew Mitigation:** Configured `spark.sql.adaptive.enabled` and `skewJoin.enabled` to dynamically coalesce shuffle partitions and split skewed device/user partitions at runtime.

## 📂 Repository Structure
```text
streaming-telemetry-lakehouse/
├── .github/workflows/ci.yml            # Automated pytest + Spark streaming unit tests
├── docs/
│   └── spark_tuning_notes.md           # Skew, shuffle, and small-file benchmarks
├── src/
│   ├── producer/
│   │   └── event_generator.py          # Synthetic Kafka producer with duplicates & late events
│   ├── streaming/
│   │   └── silver_stream_processor.py  # Watermarked deduplication & schema enforcement
│   └── maintenance/
│       └── compact_delta_tables.py     # Small-file compaction & Z-Ordering job
├── tests/
│   └── test_stream_dedup.py            # PySpark streaming logic unit tests
├── docker-compose.yml                  # Local Kafka + Zookeeper stack
├── requirements.txt
└── README.md
```

## 🚀 Quickstart
```bash
# 1. Start local Kafka broker (optional for local stream testing)
docker-compose up -d

# 2. Install dependencies & run unit tests
pip install -r requirements.txt
pytest tests/ -v
```
