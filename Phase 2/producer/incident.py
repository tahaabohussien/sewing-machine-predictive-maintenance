"""Demo helper: SIMULATES one machine wearing out, so the audience can watch its risk climb.

    docker compose exec producer python incident.py --machine M0042

These readings are invented and carry no label, so they never enter the live accuracy numbers.
"""
import argparse
import json
import os
import random
import time
from datetime import datetime, timezone

from confluent_kafka import Producer

from producer import readings

p = argparse.ArgumentParser()
p.add_argument("--machine", default="M0042")
p.add_argument("--seconds", type=int, default=45)
a = p.parse_args()

# Use the machine's real line, type and age (the file has 100,000 rows, so every machine is in it)
real = next((r for _, r in zip(range(100_000), readings()) if r["machine_id"] == a.machine), None)
if real is None:
    p.error(f"unknown machine {a.machine}; use M0000 to M0599")
fixed = {k: real[k] for k in ("machine_id", "factory_line", "machine_type", "machine_age_months")}

producer = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"]})
base_id = 9_000_000_000_000_000 + int(time.time()) * 1000
for i in range(a.seconds):
    w = i / max(a.seconds - 1, 1)                       # wear: 0 = healthy, 1 = about to fail
    now = datetime.now(timezone.utc)
    n = lambda s: random.gauss(0, s)                    # sensor noise
    r = {
        "reading_id": base_id + i, "event_time": now.strftime("%Y-%m-%dT%H:%M:%S"),
        **fixed, "shift": "morning", "fabric_type": "denim",
        "operator_experience_yrs": 3.0, "days_since_maintenance": 48.0,
        "needle_changes_7d": 3.0, "spindle_speed_rpm": 4000 + n(40), "stitches_per_min": 3880 + n(40),
        "motor_temp_c": 76 + 15 * w + n(.6), "vibration_mm_s": 2.4 + 3.4 * w + n(.1),
        "motor_current_a": 3.2 + .7 * w + n(.04), "thread_tension_cn": 134 + n(4),
        "oil_pressure_kpa": 222 - 62 * w + n(3), "noise_db": 75 + 9 * w + n(.4),
        "humidity_pct": 52.0, "ambient_temp_c": 24.0, "failure_within_24h": None,
        "simulated": True, "sent_at": now.isoformat(timespec="milliseconds"),
    }
    producer.produce(os.environ["TOPIC"], key=a.machine, value=json.dumps(r))
    producer.poll(0)
    print(f"{a.machine} vibration={r['vibration_mm_s']:.2f} mm/s  temp={r['motor_temp_c']:.1f} C  "
          f"oil={r['oil_pressure_kpa']:.0f} kPa")
    time.sleep(1)
producer.flush()
