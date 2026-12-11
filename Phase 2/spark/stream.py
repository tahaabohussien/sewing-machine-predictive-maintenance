"""Kafka -> Spark Structured Streaming -> MLlib model from Phase 1 -> MongoDB."""
import json
import os
from datetime import datetime, timezone

from pymongo import ASCENDING, DESCENDING, MongoClient, UpdateOne
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F

from actions import add_cause_and_action

MONGO_URI = os.environ["MONGO_URI"]
CRITICAL = 0.90                                  # at or above: act now. Alert threshold..CRITICAL: "high"
META = json.load(open("/model/metadata.json"))
THRESHOLD = META["threshold"]                    # tuned on the Phase 1 validation set


# ---------- MongoDB sink ----------
def create_indexes():
    db = MongoClient(MONGO_URI).factory
    db.readings.create_index([("stored_at", DESCENDING)], expireAfterSeconds=6 * 3600)   # keep 6 hours
    db.readings.create_index([("machine_id", ASCENDING), ("sent_at", DESCENDING)])
    db.readings.create_index([("sent_at", DESCENDING)])
    db.alerts.create_index([("sent_at", DESCENDING)])
    db.line_metrics.create_index([("window_start", DESCENDING)])


def upsert(rows, collection):
    """Runs on each Spark partition. Upserting by _id means a retried batch or a duplicated reading
    overwrites itself and is never counted twice."""
    now = datetime.now(timezone.utc)
    ops = []
    for row in rows:
        doc = row.asDict()
        doc["stored_at"] = now
        ops.append(UpdateOne({"_id": doc.pop("_id")}, {"$set": doc}, upsert=True))
    if ops:
        with MongoClient(MONGO_URI) as client:
            client.factory[collection].bulk_write(ops, ordered=False)


def write_readings(batch, batch_id):
    batch = batch.dropDuplicates(["_id"]).persist()
    batch.foreachPartition(lambda rows: upsert(rows, "readings"))
    batch.filter("alert").foreachPartition(lambda rows: upsert(rows, "alerts"))
    n = batch.count()
    if n:
        print(f"batch {batch_id}: {n} readings, {batch.filter('alert').count()} alerts")
    batch.unpersist()


def write_line_metrics(batch, _batch_id):
    batch.foreachPartition(lambda rows: upsert(rows, "line_metrics"))


# ---------- Streaming job ----------
spark = (SparkSession.builder.appName("sewing-pdm-stream")
         .config("spark.sql.shuffle.partitions", "4")          # small batches: 200 would be pure overhead
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")
spark.sparkContext.addPyFile("/app/actions.py")
create_indexes()

# 1. Spark Kafka consumer
raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"])
       .option("subscribe", os.environ["TOPIC"])
       .option("startingOffsets", "earliest")
       .option("maxOffsetsPerTrigger", 5000)                   # stay responsive when catching up
       .option("failOnDataLoss", "false")
       .load())

# 2. JSON -> typed columns (schema saved in Phase 1). Broken messages have no id and are dropped.
schema = META["input_schema"] + ", sent_at TIMESTAMP, simulated BOOLEAN"
readings = (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("r")).select("r.*")
            .filter("reading_id IS NOT NULL AND machine_id IS NOT NULL AND sent_at IS NOT NULL")
            .withColumnRenamed("failure_within_24h", "actual_failure"))   # only to measure live accuracy

# 3. MLlib: cleaning, imputing, encoding and GBT are all inside the saved Phase 1 pipeline
model = PipelineModel.load("/model/spark_pipeline")
scored = (model.transform(readings)
          .withColumn("risk", F.round(vector_to_array("probability")[1], 4))
          .withColumn("alert", F.col("risk") >= THRESHOLD)
          .withColumn("severity", F.when(F.col("risk") >= CRITICAL, "critical").when(F.col("alert"), "high")
                      .otherwise("normal"))
          .withColumn("simulated", F.coalesce("simulated", F.lit(False))))

# 4a. Every scored reading, with cause and corrective action
out = add_cause_and_action(scored).select(
    F.col("reading_id").alias("_id"), "sent_at", "event_time", "machine_id", "factory_line", "machine_type",
    "shift", "fabric_type", "motor_temp_c", "vibration_mm_s", "motor_current_a", "oil_pressure_kpa", "noise_db",
    "days_since_maintenance", "needle_changes_7d", "risk", "alert", "severity", "cause", "action",
    "actual_failure", "simulated")
(out.writeStream.queryName("readings").foreachBatch(write_readings)
 .option("checkpointLocation", "/checkpoints/readings").trigger(processingTime="2 seconds").start())

# 4b. Windowed aggregation: one row per production line per 10 seconds (real data only, no incident demo)
lines = (scored.filter("NOT simulated").withWatermark("sent_at", "30 seconds")
         .dropDuplicatesWithinWatermark(["reading_id"])        # a resent reading must not count twice
         .groupBy(F.window("sent_at", "10 seconds"), "factory_line")
         .agg(F.count("*").alias("readings"), F.sum(F.col("alert").cast("int")).alias("alerts"),
              F.avg("risk").alias("avg_risk"))
         .select(F.concat_ws("|", F.col("window.start").cast("string"), "factory_line").alias("_id"),
                 F.col("window.start").alias("window_start"), "factory_line", "readings", "alerts", "avg_risk"))
(lines.writeStream.queryName("line_metrics").outputMode("update").foreachBatch(write_line_metrics)
 .option("checkpointLocation", "/checkpoints/line_metrics").trigger(processingTime="5 seconds").start())

print(f"streaming started | model: {META['best_spark_model']} | alert threshold: {THRESHOLD:.3f}")
spark.streams.awaitAnyTermination()
