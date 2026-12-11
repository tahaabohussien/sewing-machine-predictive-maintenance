"""One-off preparation from the Phase 1 dataset (already run; its outputs are in the repo).

1. data/stream_sample.csv.gz : readings from the Phase 1 TEST period (from 7 Nov 2025), which the
   model never saw in training. Duplicates and missing values are kept on purpose.
2. spark/limits.json         : normal limits per sensor, from HEALTHY readings in the TRAINING period.

Usage: python scripts/prepare_data.py "<folder with part_*.csv>"
"""
import glob
import json
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
TEST_START, TRAIN_END, ROWS = "2025-11-07", "2025-09-13", 100_000

files = sorted(glob.glob(f"{sys.argv[1]}/part_*.csv"))[:4]
df = pd.concat([pd.read_csv(f) for f in files], ignore_index=True)

test = df[df.event_time >= TEST_START].sort_values(["event_time", "reading_id"], kind="stable")
start = test.iloc[: ROWS]
start.to_csv(ROOT / "data/stream_sample.csv.gz", index=False, compression={"method": "gzip", "mtime": 0})
print(f"sample: {len(start):,} rows, {start.event_time.min()} to {start.event_time.max()}, "
      f"failure rate {start.failure_within_24h.mean():.3f}, duplicates {start.reading_id.duplicated().sum()}")

healthy = df[(df.event_time < TRAIN_END) & (df.failure_within_24h == 0)]
limits = {}
for col, side in [("vibration_mm_s", "high"), ("motor_temp_c", "high"), ("oil_pressure_kpa", "low"),
                  ("days_since_maintenance", "high"), ("needle_changes_7d", "high"),
                  ("motor_current_a", "high"), ("noise_db", "high")]:
    s = healthy[col].dropna()
    limits[col] = {"side": side, "median": round(float(s.median()), 3),
                   "limit": round(float(s.quantile(0.95 if side == "high" else 0.05)), 3)}
(ROOT / "spark/limits.json").write_text(json.dumps(limits, indent=2) + "\n")
print(json.dumps(limits, indent=2))
