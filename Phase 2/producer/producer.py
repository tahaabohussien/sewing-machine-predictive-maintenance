"""Data source: replays factory sensor readings into Kafka, one JSON message per reading.

Key = machine_id, so all readings of one machine stay in order in the same partition.
"""
import csv
import gzip
import json
import os
import time
from datetime import datetime, timezone

from confluent_kafka import Producer

TOPIC = os.environ["TOPIC"]
RATE = float(os.getenv("RATE", "50"))
FILE = os.getenv("DATA_FILE", "/data/stream_sample.csv.gz")
TEXT = {"event_time", "machine_id", "factory_line", "machine_type", "shift", "fabric_type"}
INTEGER = {"reading_id", "failure_within_24h"}


def parse(row):
    """CSV text -> typed values. An empty cell is a sensor that sent nothing, so it becomes null."""
    out = {}
    for k, v in row.items():
        out[k] = None if v == "" else v if k in TEXT else int(v) if k in INTEGER else float(v)
    return out


def readings():
    """Endless replay. Each extra loop shifts reading_id so ids stay unique."""
    loop = 0
    while True:
        with gzip.open(FILE, "rt", newline="") as f:
            for row in csv.DictReader(f):
                r = parse(row)
                r["reading_id"] += loop * 10_000_000_000
                yield r
        loop += 1


def on_delivery(err, _msg):
    if err:
        print("delivery failed:", err)


def main():
    producer = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],
                         "enable.idempotence": True, "linger.ms": 50})
    print(f"sending {RATE:g} readings/s to '{TOPIC}'")
    next_send, sent = time.monotonic(), 0
    for r in readings():
        r["sent_at"] = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
        producer.produce(TOPIC, key=r["machine_id"], value=json.dumps(r), on_delivery=on_delivery)
        producer.poll(0)
        sent += 1
        if sent % 1000 == 0:
            print(f"sent {sent:,} readings")
        next_send = max(next_send + 1 / RATE, time.monotonic() - 1)
        time.sleep(max(0, next_send - time.monotonic()))


if __name__ == "__main__":
    main()
