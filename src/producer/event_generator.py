from datetime import datetime, timedelta, timezone
import json
import random
import time
import uuid


def generate_event_batch(batch_size: int = 10) -> list[dict]:
  """Generates synthetic telemetry events including intentional duplicates

  and out-of-order timestamps to validate streaming deduplication.
  """
  events = []
  now = datetime.now(timezone.utc)

  for _ in range(batch_size):
    event = {
        "event_id": str(uuid.uuid4()),
        "device_id": f"sensor_{random.randint(1, 50):03d}",
        "region": random.choice(["us-east", "us-west", "eu-central"]),
        "metric_value": round(random.uniform(10.0, 99.9), 2),
        "event_timestamp": now.isoformat(),
    }
    events.append(event)

  # Inject a duplicate of the first event with a slight delay
  if events:
    duplicate = events[0].copy()
    events.append(duplicate)

  # Inject a late-arriving event (5 minutes behind)
  late_event = {
      "event_id": str(uuid.uuid4()),
      "device_id": "sensor_001",
      "region": "us-east",
      "metric_value": 42.5,
      "event_timestamp": (now - timedelta(minutes=5)).isoformat(),
  }
  events.append(late_event)

  return events


if __name__ == "__main__":
  sample = generate_event_batch(3)
  print(json.dumps(sample, indent=2))
