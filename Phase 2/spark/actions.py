"""Turns an alert into a corrective action.

The model says WHETHER a machine is at risk. These rules say WHAT to check first: each sensor is
compared with its normal limit (95th percentile of healthy Phase 1 readings, or 5th for oil
pressure), and the one furthest past its limit becomes the main cause.
"""
import json
from pathlib import Path

from pyspark.sql import functions as F

LIMITS = json.loads((Path(__file__).parent / "limits.json").read_text())

# sensor -> (cause, corrective action)
RULES = {
    "vibration_mm_s": ("High vibration", "Inspect bearings and needle bar; tighten loose mountings"),
    "motor_temp_c": ("Motor overheating", "Clean motor fan and vents; check belt tension; reduce speed until cool"),
    "oil_pressure_kpa": ("Low oil pressure", "Top up oil; check oil pump, filter and lines for leaks"),
    "days_since_maintenance": ("Overdue service", "Bring the full preventive service forward to today"),
    "needle_changes_7d": ("Frequent needle breakage", "Check needle size against fabric; realign needle plate and hook timing"),
    "motor_current_a": ("High motor current", "Check for mechanical drag or jammed thread; test motor windings"),
    "noise_db": ("Abnormal noise", "Inspect gears and hook assembly; lubricate moving parts"),
}
SENSOR_FAULT = ("Vibration sensor fault", "Verify or replace the vibration sensor, then re-check the machine")
GENERAL = ("Combined wear", "Run a full inspection: no single sensor is past its limit")
VIBRATION_MAX = 12.0    # same cap as the Phase 1 model: above this the reading is a sensor spike


def excess(sensor):
    """0 = typical healthy value, 1 = exactly at the limit, above 1 = past it. Works for both sides."""
    lim = LIMITS[sensor]
    return (F.col(sensor) - lim["median"]) / (lim["limit"] - lim["median"])


def add_cause_and_action(df):
    candidates = F.array(*[
        F.struct(F.coalesce(excess(s), F.lit(0.0)).alias("excess"), F.lit(s).alias("sensor"),
                 F.lit(cause).alias("cause"), F.lit(action).alias("action"))
        for s, (cause, action) in RULES.items()])
    df = df.withColumn("_top", F.array_max(candidates))      # structs compare by first field: excess
    fault = F.col("vibration_mm_s") > VIBRATION_MAX
    past = F.col("_top.excess") > 1

    def pick(field, i):
        return F.when(fault, F.lit(SENSOR_FAULT[i])).when(past, F.col(f"_top.{field}")).otherwise(F.lit(GENERAL[i]))

    return df.withColumn("cause", pick("cause", 0)).withColumn("action", pick("action", 1)).drop("_top")
