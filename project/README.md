# Real-Time Customer Churn Analytics

**Kafka → Spark Structured Streaming → MLlib → PostgreSQL → Grafana**

Data Analytics semester project, student no. B221202051.

The project replays telecom customer records as a live event stream. Every
event goes through a 3-broker Apache Kafka cluster to Spark Structured
Streaming. A saved MLlib pipeline cleans the event, builds its features and
predicts whether the customer will churn. The predictions go to PostgreSQL and
appear on a Grafana dashboard that refreshes every 5 seconds. A second consumer
group archives every raw event in PostgreSQL.

## Architecture

```
 data/stream.csv ─► producer ──► Kafka topic "telco-events" (3 partitions, RF 2,
   (1,409 rows)    (JSON, key    brokers kafka1..3, KRaft controllers, no ZooKeeper)
                    customerID)        │                         │
                                       │ group A                 │ group B
                                       ▼                         ▼
                         Spark Structured Streaming       archive consumer
                         - from_json → columns            - raw JSON → raw_events
                         - MLlib PipelineModel
                         - foreachBatch every 5 s
                                       │
                                       ▼
                     PostgreSQL: predictions, stream_progress, model_metrics
                                       │ SQL, refresh 5 s
                                       ▼
                         Grafana "Telco Churn Monitor"  (http://localhost:3000)
```

## Project layout

| Path | Purpose |
|---|---|
| `docker-compose.yml` | All services: 3 Kafka brokers, topic init, PostgreSQL, data prep, trainer, Spark streaming, archiver, producer, Grafana |
| `prepare/split_dataset.py` | Stratified 80/20 split → `data/history.csv` (training) and `data/stream.csv` (streamed) |
| `spark/common.py` | Shared schemas and the pre-processing pipeline stages (used by training **and** streaming) |
| `spark/train_model.py` | Trains and tunes Logistic Regression, Random Forest and GBT (3-fold CV), evaluates them on a test set, saves the best pipeline to `models/` |
| `spark/stream_predict.py` | Structured Streaming job: Kafka → parse → model → idempotent PostgreSQL sink, plus a `StreamingQueryListener` |
| `producer/producer.py` | Kafka producer: one JSON message per CSV row (`acks=all`, idempotent) |
| `archiver/archive_consumer.py` | Consumer group B: stores raw events in `raw_events` |
| `postgres/init.sql` | Table definitions |
| `grafana/` | Provisioned data source and dashboard (`build_dashboard.py` generates the JSON) |
| `docs/` | Documentation sources: `make_figures.py` (charts), `build_docs.py` (HTML for the PDF), `live_results.sql` (run summary), `evidence/` (logs and CLI output of the test run), `screenshots/` |
| `models/` | Saved pipeline (`churn_pipeline/`), `metrics.json`, test-set scores |

## Requirements

* Docker Desktop with Docker Compose v2, about 6 GB of memory for Docker
* Internet access on the first build (images, Python packages, Kafka connector jars)

## Running

```bash
docker compose up -d --build
```

This one command starts everything in the correct order:

1. `kafka1`, `kafka2`, `kafka3` form the KRaft cluster; `kafka-init` creates the topic.
2. `prepare` splits the dataset (skipped if the split already exists).
3. `trainer` trains the models (skipped if `models/churn_pipeline` exists; use `FORCE_TRAIN=1` to retrain).
4. `spark-streaming`, `archiver` and `producer` start; the producer sends 2 messages per second (`RATE`).

| What | Where |
|---|---|
| Grafana dashboard | <http://localhost:3000> (anonymous view; admin / admin to edit) |
| Spark UI (Structured Streaming tab) | <http://localhost:4040/StreamingQuery/> |
| PostgreSQL | `localhost:5432`, database `analytics`, user `spark` / `spark` |
| Kafka from the host | `localhost:9092,localhost:9094,localhost:9096` |

Useful commands:

```bash
docker compose logs -f spark-streaming     # micro-batches with sample predictions
docker compose logs -f producer            # send progress
docker compose exec kafka1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:19092 --describe --topic telco-events
docker compose exec kafka1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka1:19092 --describe --group telco-archive
docker compose exec postgres psql -U spark -d analytics -c "SELECT count(*), avg(prediction) FROM predictions"

RATE=5 docker compose up -d producer        # replay again, faster
FORCE_TRAIN=1 docker compose up trainer    # retrain the models
docker compose down -v                      # stop and delete all data
```

If a host port is already taken, override it, e.g.
`GRAFANA_PORT=3001 PG_PORT=5433 docker compose up -d`.
The variables are `KAFKA1_PORT`, `KAFKA2_PORT`, `KAFKA3_PORT`, `PG_PORT`, `SPARK_UI_PORT` and `GRAFANA_PORT`.

## Dataset

IBM Telco Customer Churn (Kaggle: <https://www.kaggle.com/datasets/blastchar/telco-customer-churn>),
7,043 customers × 21 columns, target `Churn` (26.5 % "Yes"). A copy is in `data/`.
