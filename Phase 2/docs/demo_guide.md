# Demo guide (about 5 minutes)

**Before class:** start Docker Desktop, run `docker compose up -d`, and open http://localhost:8501.
Give it 5 minutes so the charts have data. After the first build no internet is needed.

1. **Architecture (30 s).** Show the diagram in the README, then `docker compose ps`: one container per stage.
2. **Data source and Kafka (45 s).** Open `producer/producer.py`, then print 3 raw messages with the console
   consumer command from the README. Point out the key (machine) and the empty sensor values.
3. **Spark and MLlib (90 s).** Open `spark/stream.py`. Follow the numbered comments: Kafka consumer, schema, saved
   Phase 1 model, two sinks. Show `docker compose logs --tail 5 spark`.
4. **Live dashboard (45 s).** *Live floor*: the numbers move on their own. *Insights and actions*: read one finding.
5. **Incident (60 s).** Open *Machine detail*, choose M0042, then run
   `docker compose exec producer python incident.py --machine M0042`. Vibration and temperature rise, oil pressure
   falls, and after about 15 seconds the risk crosses the threshold and a corrective action appears.
   Say clearly that this incident is simulated.
6. **Is it right? (30 s).** *Model and pipeline*: live precision and recall sit next to the Phase 1 test results.

## Questions you may get

- **Why Kafka and not straight into Spark?** It separates the two. If Spark stops, messages wait in Kafka and Spark
  catches up. You can show it: `docker compose stop spark`, wait, `docker compose start spark`.
- **Why GBT when XGBoost scored higher in Phase 1?** GBT is a native MLlib model, so cleaning and prediction load as
  one Spark pipeline. The cost is small: F1 0.619 against 0.645.
- **How do you avoid counting a reading twice?** Upserts by reading id, plus Spark checkpoints.
- **Is it real time?** It is micro-batch: a new batch every 2 seconds, about 1.5 seconds from sensor to database.
- **What does the watermark do?** It waits 30 seconds for late readings, then closes the window and frees memory.
- **Why MongoDB?** Readings are JSON documents, writes are frequent, and old readings expire by themselves (TTL index).
- **Why not Power BI?** The task allows any tool. This one refreshes every 2 seconds and runs in Docker with the rest.
- **Precision is only about 62%?** Failures are about 4% of readings, so a random alert would be right 4% of the time.
