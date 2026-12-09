import json
import pytest
from pyspark.sql import SparkSession
from src.streaming.silver_stream_processor import transform_bronze_to_silver


@pytest.fixture(scope="session")
def spark():
  return (
      SparkSession.builder.master("local[1]")
      .appName("streaming-unit-tests")
      .getOrCreate()
  )


def test_transform_bronze_to_silver_deduplicates_events(spark):
  raw_payloads = [
      (json.dumps({
          "event_id": "evt-100",
          "device_id": "sensor_001",
          "region": "us-east",
          "metric_value": 75.4,
          "event_timestamp": "2026-12-08T12:00:00Z",
      }),),
      # Duplicate event_id + timestamp
      (json.dumps({
          "event_id": "evt-100",
          "device_id": "sensor_001",
          "region": "us-east",
          "metric_value": 75.4,
          "event_timestamp": "2026-12-08T12:00:00Z",
      }),),
      # Corrupt / missing event_id record (should be filtered out)
      (json.dumps({
          "device_id": "sensor_002",
          "metric_value": 12.0,
      }),),
  ]

  raw_df = spark.createDataFrame(raw_payloads, ["value"])
  silver_df = transform_bronze_to_silver(raw_df)
  results = silver_df.collect()

  assert len(results) == 1
  assert results[0]["event_id"] == "evt-100"
  assert results[0]["device_id"] == "sensor_001"
