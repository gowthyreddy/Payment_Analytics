# Payment Analytics Pipeline

Real-time billing analytics pipeline that tracks MRR (Monthly Recurring Revenue) as subscription events stream through Kafka, with results stored in ClickHouse for querying.

## Stack

- **Apache Kafka** — event streaming (KRaft mode, no Zookeeper)
- **ClickHouse** — columnar storage for analytics queries
- **Apache Flink** — stateful stream processing (optional, see `flink_mrr.py`)
- **Python** — data generation and lightweight stream processing
- **Docker Compose** — local infrastructure

## How it works

Subscription lifecycle events (`created`, `upgraded`, `downgraded`, `canceled`, `renewed`, `payment_*`) are produced to a Kafka topic. A stream processor consumes these events and maintains running MRR state per currency — no batch recomputation on each query. MRR snapshots and subscription state are written to ClickHouse as events arrive.

```
synthetic_data.py → kafka_producer.py → Kafka → mrr_clickhouse_processor.py → ClickHouse
                                               → flink_mrr.py (alternative)  → mrr-metrics topic
```

## Setup

**Prerequisites:** Docker, Python 3.10+

```bash
# Start Kafka and ClickHouse
./kafka.sh start

# Create the topic
./kafka.sh create-topic

# Install dependencies
pip install -r requirements.txt
```

## Running

**Generate and send historical data (batch):**
```bash
python kafka_producer.py batch --count 5000 --days-back 30
```

**Stream live events:**
```bash
python kafka_producer.py stream --rate 5
```

**Start the MRR processor (writes to ClickHouse):**
```bash
python mrr_clickhouse_processor.py --from-beginning
```

**Lightweight processor (Kafka in → Kafka out, no ClickHouse):**
```bash
python mrr_processor.py --from-beginning
```

**Flink job:**
```bash
python flink_mrr.py
```

## Querying

Connect to ClickHouse and run queries from `analytics.sql`:

```bash
docker exec -it clickhouse clickhouse-client --database billing_analytics
```

Key tables:
- `subscription_events` — raw event log
- `mrr_snapshots` — MRR value after every state-changing event
- `subscription_state` — current state per subscription (ReplacingMergeTree)

## Kafka utilities

```bash
./kafka.sh status          # check what's running
./kafka.sh consume         # tail all messages from beginning
./kafka.sh consume-latest  # tail new messages only
./kafka.sh reset           # wipe all data and volumes
```

Kafka UI is available at `http://localhost:8080` when the stack is running.

## Project structure

```
.
├── docker-compose.yml
├── kafka.sh
├── synthetic_data.py          # event generator
├── kafka_producer.py          # produces events to Kafka
├── mrr_processor.py           # stateful MRR processor (Kafka → Kafka)
├── mrr_clickhouse_processor.py # MRR processor with ClickHouse output
├── flink_mrr.py               # Flink version of the MRR processor
├── analytics.sql              # ClickHouse queries
└── clickhouse/
    └── init/
        └── 01_schema.sql      # table definitions, auto-applied on container start
```
