# Predictive maintenance for sewing machines (Big Data Project 2026)

Predicts whether a sewing machine in a garment factory will fail within the next 24 hours.

- **[Phase 1](Phase%201)**: 23 million sensor readings processed with Spark, four models compared, SHAP explanations.
- **[Phase 2](Phase%202)**: the model running live: Kafka, Spark Structured Streaming, MLlib, MongoDB and a
  real-time dashboard, all in Docker. Start here: `cd "Phase 2"` then `docker compose up -d --build`.
