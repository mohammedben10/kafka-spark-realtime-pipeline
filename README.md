# Kafka + Spark Real-Time Pipeline

[![Live Demo](https://img.shields.io/badge/Live_Demo-coming_soon-lightgrey?style=for-the-badge)](#deployment)
[![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-3.9-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Apache Spark](https://img.shields.io/badge/Apache_Spark-3.5-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Docker](https://img.shields.io/badge/Docker_Compose-ready-2496ED?logo=docker&logoColor=white)](https://www.docker.com/)

An end-to-end **streaming analytics** stack: e-commerce order events are produced to
**Kafka**, consumed by a Python service, and aggregated in **Spark Structured Streaming**
with event-time windows and watermarks. A batch Spark job runs the same analytics over a
generated historical dataset for comparison.

---

## Problem & Overview

Batch dashboards answer *"what happened yesterday"*. Fraud, inventory and pricing teams need
*"what is happening right now"*. A streaming pipeline has to handle out-of-order events,
late arrivals, and replayable history without duplicating data.

This project demonstrates the core building blocks:

- **Durable log** — Kafka (KRaft mode, no ZooKeeper) stores order events keyed by order id.
- **Real-time client** — a Python `confluent-kafka` consumer maintains running revenue by
  category and shuts down gracefully on SIGINT/SIGTERM.
- **Event-time streaming** — Spark reads the topic, parses a typed schema, applies a
  **30-second watermark**, and computes **1-minute tumbling windows** per category.
- **Batch parity** — a Spark batch job computes the same revenue aggregation over a
  reproducible synthetic dataset, so streaming and batch outputs can be reconciled.
- **Observability** — Kafka UI for topics/consumer lag; Spark master UI for jobs.

---

## Architecture

```mermaid
flowchart LR
    P["producer.py<br/>(synthetic orders)"] -->|JSON| K[("Kafka<br/>topic: orders")]

    K --> C["consumer.py<br/>running revenue"]
    K --> S["spark_streaming.py<br/>watermark 30s + 1-min windows"]

    G["scripts/generate_sales.py"] --> CSV[("data/sales.csv")]
    CSV --> B["spark_batch.py<br/>groupBy region/category"]

    S --> OUT1[("data/out/streaming_revenue")]
    B --> OUT2[("data/out/batch_summary")]
    K --> UI["Kafka UI :8085"]
```

**Delivery semantics:** the streaming job uses `startingOffsets=latest` and a checkpoint
directory under `data/out/_checkpoints`, so restarts resume exactly where they stopped.

---

## Tech Stack

| Layer | Technology |
| :--- | :--- |
| Broker | Apache Kafka 3.9 (KRaft, single node) |
| Stream processing | Apache Spark 3.5 Structured Streaming |
| Batch processing | Spark DataFrame API / Parquet |
| Clients | Python 3.11, `confluent-kafka` |
| Ops UI | Kafka UI (`provectuslabs/kafka-ui`), Spark Master UI |
| Runtime | Docker Compose |

---

## Project Structure

```
kafka-spark-realtime-pipeline/
├── producer.py            # publish synthetic orders
├── consumer.py            # running revenue consumer
├── spark_streaming.py     # Structured Streaming (Kafka -> windows -> parquet)
├── spark_batch.py         # batch analytics over data/sales.csv
├── config.py              # env-driven settings + demo catalogue
├── scripts/generate_sales.py
├── Dockerfile             # python client image
└── docker-compose.yaml    # kafka, kafka-ui, spark master/worker, jobs
```

---

## Local Setup

**Prerequisites:** Docker with Compose v2, ~4 GB free RAM (Spark), Python 3.11 for host-side clients.

```bash
git clone https://github.com/mohammedben10/kafka-spark-realtime-pipeline.git
cd kafka-spark-realtime-pipeline
cp .env.example .env
```

### 1. Start Kafka + UI

```bash
docker compose up -d
docker compose ps                 # wait until kafka is healthy
```

- Kafka UI: **http://localhost:8085**
- Bootstrap (host): `localhost:9092` · (containers): `kafka:29092`

### 2. Produce and consume events

```bash
# 20 events through the containerised client
docker compose --profile pipeline run --rm producer

# consumer (reads from the beginning, stops after 10s idle)
docker compose --profile pipeline run --rm consumer
```

Or run the clients on your host:

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python producer.py --count 50 --interval 0.1
python consumer.py --timeout 10
```

### 3. Spark batch analytics

```bash
python scripts/generate_sales.py --rows 50000     # creates data/sales.csv
docker compose --profile batch up -d spark-master spark-worker
docker compose --profile batch run --rm spark-batch
# Spark UI: http://localhost:8081
```

### 4. Spark Structured Streaming

```bash
# terminal 1 — start streaming job (downloads the Kafka connector on first run)
docker compose --profile streaming up spark-streaming

# terminal 2 — feed it events
docker compose --profile pipeline run --rm producer
```

Aggregated windows print to the console every 10 seconds and land in
`data/out/streaming_revenue`.

### 5. Tear down

```bash
docker compose --profile batch --profile streaming down -v
```

---

## Event Schema

```json
{
  "order_id": 42,
  "product": "Laptop Pro 14",
  "category": "electronics",
  "region": "casablanca",
  "quantity": 2,
  "unit_price": 1499.0,
  "amount": 2998.0,
  "ts": "2026-11-30T15:42:10.512Z"
}
```

`ts` is the **event time** used for watermarks and windows — not the processing time.

---

## Design Notes

- **Watermark (30 s)** bounds state growth and lets late events still update open windows.
- **Tumbling 1-minute windows** keep the demo's output readable; change to `"5 minutes"`
  in `spark_streaming.py` for a more realistic cadence.
- **Dual listeners** (`INTERNAL://kafka:29092`, `EXTERNAL://localhost:9092`) are required so
  containers and host clients both resolve a reachable broker address.
- **`spark.sql.shuffle.partitions=4`** — the default 200 is pathological for tiny datasets.
- **Writable Ivy cache** — the `apache/spark` image has no writable home directory by default,
  so Compose sets `HOME=/tmp` and `spark.jars.ivy=/tmp/.ivy2`; without this, `--packages`
  fails while writing the resolved dependency descriptor.
- The batch job filters `sale_amount > 100` to demonstrate predicate pushdown in `explain()`.

---

## Deployment

This is **infrastructure**, not a web app — it is meant to run on a VM or a local Docker
host, not a free PaaS. For a public demo:

```bash
# any 4 GB Linux VM with Docker
git clone <repo> && cd kafka-spark-realtime-pipeline
docker compose up -d
docker compose --profile streaming up -d spark-streaming
```

Expose only **Kafka UI (8085)** behind auth/reverse-proxy; never expose port 9092 publicly.
A screen-recording or GIF of the streaming console output is the most effective portfolio
artefact — paste it where the badge placeholder is.

---

## Troubleshooting

| Symptom | Fix |
| :--- | :--- |
| `Connection refused localhost:9092` from a container | Use `kafka:29092` inside Compose (set in compose env) |
| Spark job stuck downloading packages | First run needs Maven access for the Kafka connector |
| `data/sales.csv` missing | `python scripts/generate_sales.py` |
| Windows path errors in Spark | Keep the repo under a short path; Spark dislikes spaces |
| Old offsets after restart | Streaming uses checkpoints; delete `data/out/_checkpoints` to replay |

## License

MIT
