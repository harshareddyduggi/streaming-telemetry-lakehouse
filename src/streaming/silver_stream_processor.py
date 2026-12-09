from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("device_id", StringType(), False),
    StructField("region", StringType(), True),
    StructField("metric_value", DoubleType(), True),
    StructField("event_timestamp", TimestampType(), False),
])


def get_tuned_spark_session(app_name: str = "StreamingTelemetryLakehouse") -> SparkSession:
  """Configures Spark with Adaptive Query Execution (AQE) and Delta optimizations."""
  return (
      SparkSession.builder.appName(app_name)
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .config("spark.sql.adaptive.skewJoin.enabled", "true")
      .config("spark.databricks.delta.optimizeWrite.enabled", "true")
      .getOrCreate()
  )


def transform_bronze_to_silver(
    raw_df: DataFrame, watermark_delay: str = "15 minutes"
) -> DataFrame:
  """Parses raw JSON payloads, filters corrupt records, and deduplicates late events

  using a bounded watermark state store.
  """
  parsed_df = (
      raw_df.select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("data"))
      .select("data.*")
      .filter(F.col("event_id").isNotNull() & F.col("event_timestamp").isNotNull())
  )

  deduped_df = (
      parsed_df.withWatermark("event_timestamp", watermark_delay)
      .dropDuplicates(["event_id", "event_timestamp"])
      .withColumn("event_date", F.to_date("event_timestamp"))
      .withColumn("ingested_at", F.current_timestamp())
  )

  return deduped_df


def run_kafka_to_silver_stream(
    spark: SparkSession,
    kafka_bootstrap: str,
    topic: str,
    silver_path: str,
    checkpoint_path: str,
) -> None:
  """Executes Structured Streaming micro-batch ingestion from Kafka into Silver Delta."""
  raw_stream = (
      spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", kafka_bootstrap)
      .option("subscribe", topic)
      .option("startingOffsets", "latest")
      .option("failOnDataLoss", "false")
      .load()
  )

  silver_stream = transform_bronze_to_silver(raw_stream)

  query = (
      silver_stream.writeStream.format("delta")
      .outputMode("append")
      .option("checkpointLocation", checkpoint_path)
      .option("mergeSchema", "true")
      .partitionBy("event_date")
      .trigger(processingTime="1 minute")
      .start(silver_path)
  )
  query.awaitTermination()
