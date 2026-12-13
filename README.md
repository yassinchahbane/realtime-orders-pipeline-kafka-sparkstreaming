# Real-Time Order Processing Pipeline

A Docker Compose project that generates order events, streams them through Apache Kafka and Spark Structured Streaming, stores windowed aggregates in PostgreSQL, and displays them in a Streamlit dashboard.

## Architecture

1. **Order producer** (`producer/producer.py`)
   - Creates the `orders_events` Kafka topic with three partitions if it does not already exist.
   - Generates realistic order events and publishes them using the order category as the Kafka message key.
   - Simulates late events: by default, 15% have an event time 30 to 180 seconds in the past.

2. **Kafka** (`kafka` service)
   - Runs Apache Kafka 3.8 in KRaft mode, without ZooKeeper.
   - Accepts connections from the other containers at `kafka:9092` and exposes port `9092` on the host.

3. **Spark Structured Streaming** (`spark/streaming_job.py`)
   - Reads JSON order events from Kafka and ignores events without a valid `event_time`.
   - Uses a two-minute event-time watermark to manage late events.
   - Calculates one-minute window aggregates:
     - `orders_per_minute`: order count and total revenue for each minute.
     - `revenue_by_category`: order count and total revenue for each category and minute.
   - Writes updates to PostgreSQL using `foreachBatch` and `INSERT ... ON CONFLICT DO UPDATE`.
   - Stores Spark checkpoints in the `spark_checkpoints` Docker volume so the queries can resume after a restart.

4. **PostgreSQL** (`postgres/init.sql`)
   - Creates the `orders_per_minute` and `revenue_by_category` tables when the database volume is initialized for the first time.
   - Persists database files in the `pg_data` Docker volume.

5. **Streamlit dashboard** (`dashboard/app.py`)
   - Reads the aggregate tables from PostgreSQL.
   - Displays order and revenue metrics, orders by minute, revenue by category, and recent minute windows.
   - Refreshes automatically; the refresh interval can be changed in the sidebar.

## Project layout

```text
.
├── dashboard/
│   ├── app.py
│   ├── dockerfile
│   └── requirements.txt
├── postgres/
│   └── init.sql
├── producer/
│   ├── producer.py
│   ├── dockerfile
│   └── requirements.txt
├── spark/
│   ├── streaming_job.py
│   ├── dockerfile
│   └── requirements.txt
└── docker-compose.yml
```

## Prerequisites

- Docker Desktop with Docker Compose V2, or Docker Engine with the Compose plugin.
- Enough memory allocated to Docker to run Kafka, Spark, PostgreSQL, and the dashboard together.

No local Python or Java installation is required; the services run in containers.

## Start the pipeline

From the project directory, build the images and start all services:

```powershell
docker compose up -d --build
```

Open the dashboard at <http://localhost:8501>.

The other host-accessible services are:

| Service | Address | Default credentials |
|---|---|---|
| Streamlit dashboard | `http://localhost:8501` | None |
| Kafka | `localhost:9092` | None |
| PostgreSQL | `localhost:5432` | Database: `orders_db`; user: `spark_user`; password: `spark_password` |

These credentials are for local development only. Do not use them in a production deployment.

## Check that data is flowing

Check that the containers are running and healthy:

```powershell
docker compose ps
```

Follow the producer and Spark logs:

```powershell
docker compose logs -f producer
docker compose logs -f spark-streaming
```

The producer logs should show published events. Spark logs should show messages such as `Batch ...` and the number of aggregate rows written.

Query the aggregate tables directly:

```powershell
docker exec postgres psql -U spark_user -d orders_db -c "SELECT * FROM orders_per_minute ORDER BY window_start DESC LIMIT 5;"
docker exec postgres psql -U spark_user -d orders_db -c "SELECT * FROM revenue_by_category ORDER BY window_start DESC LIMIT 10;"
```

Spark uses `startingOffsets=latest`, so a new query without an existing checkpoint processes new Kafka events rather than replaying older ones. Give the pipeline a short time to process events before expecting rows in PostgreSQL.

## Configuration

The following environment variables are set in `docker-compose.yml`:

| Variable | Service | Default | Description |
|---|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | Producer, Spark | `kafka:9092` | Kafka address used inside the Compose network |
| `KAFKA_TOPIC` | Producer, Spark | `orders_events` | Topic for order events |
| `EVENTS_PER_SECOND` | Producer | `2` | Approximate event production rate |
| `LATE_EVENT_PROBABILITY` | Producer | `0.15` | Fraction of events generated with a delayed event time |
| `POSTGRES_HOST` | Dashboard | `postgres` | PostgreSQL host inside the Compose network |
| `POSTGRES_PORT` | Dashboard | `5432` | PostgreSQL port |
| `POSTGRES_DB` | Dashboard | `orders_db` | PostgreSQL database name |
| `POSTGRES_USER` | Dashboard, Spark, PostgreSQL | `spark_user` | PostgreSQL user |
| `POSTGRES_PASSWORD` | Dashboard, Spark, PostgreSQL | `spark_password` | PostgreSQL password |
| `POSTGRES_URL` | Spark | `jdbc:postgresql://postgres:5432/orders_db` | PostgreSQL connection URL |
| `CHECKPOINT_DIR` | Spark | `/app/checkpoints/orders` | Root directory for Spark query checkpoints |

Change these values in `docker-compose.yml` to customize the local stack.

## Restart and stop

Restart Spark while preserving its checkpoint and database data:

```powershell
docker compose restart spark-streaming
```

Rebuild and restart only the dashboard after changing its code:

```powershell
docker compose up -d --build --force-recreate dashboard
```

Stop the containers but keep the named data volumes:

```powershell
docker compose down
```

To remove the containers **and permanently delete** the PostgreSQL data and Spark checkpoints:

```powershell
docker compose down -v
```

Use `down -v` only when you intentionally want to reset the local data. The PostgreSQL initialization script runs when the database volume is first created; changing `postgres/init.sql` does not automatically rerun it against an existing volume.

## Troubleshooting

- **The dashboard still shows an old version:** rebuild and recreate it with the dashboard command above, then hard-refresh the browser (`Ctrl+F5`).
- **The dashboard says it is waiting for Spark data:** confirm the producer and Spark containers are running, inspect their logs, and wait for new events to be processed.
- **Kafka or PostgreSQL is not ready yet:** `docker compose ps` shows service health. Compose waits for Kafka and PostgreSQL health checks before starting their dependent services.
- **No rows appear in PostgreSQL:** confirm the producer is publishing events and Spark logs show successful batches. Remember that `latest` skips older Kafka messages when starting without a previous checkpoint.
- **An event is not included because it arrived too late:** events older than the current two-minute watermark may be dropped by Spark's stateful window aggregation.
- **Resetting Kafka or Spark state:** deleting the volumes with `docker compose down -v` resets both database data and checkpoints. Existing Kafka data is stored in the Kafka container in this setup and is also removed when that container is removed.
