# Phase 2: real-time predictive maintenance for sewing machines

Sensor readings stream through Kafka into Spark, the Phase 1 model scores each one, and a live
dashboard shows which machines are at risk and what to do about them.

![Pipeline architecture](bigdata.png)

| Required stage | This project |
|---|---|
| Data sources | `producer/` replays factory sensor readings as JSON (50 per second) |
| Data ingestion | Apache Kafka, topic `sensor-readings`, 3 partitions, keyed by machine |
| Data processing | Spark Structured Streaming with the Phase 1 MLlib pipeline (cleaning, imputing, encoding, GBT) |
| Storage | MongoDB: `readings`, `alerts`, `line_metrics` |
| Visualization | Streamlit dashboard that refreshes every 2 seconds (**real-time bonus**) |

## Run it

You need only Docker Desktop, with about 6 GB of free disk and 4 GB of memory.

```bash
git clone https://github.com/tahaabohussien/sewing-machine-predictive-maintenance.git
cd "sewing-machine-predictive-maintenance/Phase 2"
docker compose up -d --build
```

Open **http://localhost:8501**. The first build takes a few minutes; after that, data appears about
30 seconds after start. Spark's own interface is at http://localhost:4040.

| Task | Command |
|---|---|
| Simulate a machine wearing out | `docker compose exec producer python incident.py --machine M0042` |
| See raw Kafka messages | `docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic sensor-readings --max-messages 3` |
| See Spark batches | `docker compose logs -f spark` |
| Look inside MongoDB | `docker compose exec mongo mongosh factory` |
| Stop, keep data | `docker compose stop` |
| Stop, delete data | `docker compose down -v` |

Use PowerShell or a Linux/macOS terminal. In Git Bash, run `export MSYS_NO_PATHCONV=1` first, or it changes the
`/opt/...` path.

Change the speed with the `RATE` variable (readings per second), for example `RATE=200` in a `.env` file.

![Live dashboard](docs/dashboard_live.png)

![Insights and corrective actions](docs/dashboard_insights.png)

## How it works

1. **Producer.** Replays 100,000 readings from the Phase 1 *test* period (from 7 November 2025), which the model
   never saw in training. Missing values, sensor spikes and duplicates are left in on purpose.
2. **Kafka** stores the messages. Using the machine as key keeps each machine's readings in order.
3. **Spark** runs two streaming queries:
   - *readings* (every 2 s): parse JSON, score with the saved pipeline, add cause and action, write to MongoDB.
   - *line_metrics* (every 5 s): readings, alerts and average risk per line in 10-second windows, with a watermark.
4. **MongoDB** writes are upserts by reading id. A duplicate or a retried batch overwrites itself, so nothing is
   counted twice. The line windows drop duplicate ids inside Spark for the same reason. Checkpoints let Spark continue where it stopped. Readings are kept for 6 hours, alerts for good.
5. **Dashboard** only reads MongoDB.

### From prediction to corrective action

The model says **whether** a machine is at risk: an alert is a failure risk of 0.749 or more (the threshold tuned in
Phase 1), and 0.90 or more is critical. Rules in [`spark/actions.py`](spark/actions.py) then say **what to check
first**. Each sensor is compared with its normal limit, and the one furthest past it becomes the likely cause.

| Likely cause | Normal limit | Corrective action |
|---|---|---|
| High vibration | 3.59 mm/s | Inspect bearings and needle bar; tighten loose mountings |
| Motor overheating | 85.5 °C | Clean motor fan and vents; check belt tension; reduce speed until cool |
| Low oil pressure | 192.9 kPa (minimum) | Top up oil; check oil pump, filter and lines for leaks |
| Overdue service | 55.9 days | Bring the full preventive service forward to today |
| Frequent needle breakage | 5 changes in 7 days | Check needle size against fabric; realign needle plate and hook timing |
| High motor current | 3.73 A | Check for mechanical drag or jammed thread; test motor windings |
| Abnormal noise | 80.4 dB | Inspect gears and hook assembly; lubricate moving parts |
| Vibration sensor fault | above 12 mm/s | Verify or replace the vibration sensor, then re-check the machine |
| Combined wear | none exceeded | Run a full inspection |

Limits are the 95th percentile (5th for oil pressure) of healthy readings in the training period, computed by
[`scripts/prepare_data.py`](scripts/prepare_data.py).

## Limitations

- The data is synthetic (see Phase 1), so results show that the pipeline works, not how it would do in a real factory.
- Phase 1 generated each reading independently, so a machine's readings do not drift gradually. `incident.py`
  simulates that drift for the demo; its readings are marked `simulated` and excluded from findings and accuracy.
- The likely cause comes from limits, not from the model itself. It is a starting point for a technician.
- The corrective actions are general maintenance practice and would need review by the factory's own team.
- Kafka, Spark and MongoDB each run as a single node, which suits a laptop demo, not production.
