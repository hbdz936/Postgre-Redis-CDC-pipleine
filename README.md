# PostgreSQL to Redis CDC Pipeline

This project keeps a copy of a PostgreSQL table in Redis. When a row is inserted, updated or deleted in Postgres, the same change is applied to Redis within milliseconds.

This is called Change Data Capture (CDC). I built the pipeline myself in Python to understand how it works, without using a ready-made tool such as Debezium.

## Architecture

![Architecture](cdc_architecture.svg)

1. Postgres records every change in its write-ahead log (WAL).
2. The reader receives those changes through a replication slot and decodes them.
3. A bounded queue holds them until the writer is ready.
4. The writer applies them to Redis in batches.
5. After the changes are handled, the pipeline tells Postgres how far it got.

## What it does

- Copies inserts, updates, deletes and primary key changes
- Ignores old changes that are sent again
- Retries when Redis is unavailable
- Moves changes that fail to a dead-letter queue (DLQ), and holds later changes to the same row
- Replays the DLQ after the problem is fixed
- Copies rows that existed before the pipeline started (snapshot)
- Shows Postgres and Redis side by side on a dashboard

## Tech stack

Python, asyncio, psycopg2, PostgreSQL 17 (logical replication with `pgoutput`), Redis 7 with Lua, FastAPI, WebSockets, HTML and JavaScript, Docker Compose.

## Concepts used

| Concept | How it is used here |
|---|---|
| Replication slot | Postgres keeps changes until the pipeline confirms them |
| LSN (log position) | Tracks progress and gives each change a version |
| At-least-once delivery | A change may be sent twice, so writes must be safe to repeat |
| Version check | A Lua script applies a change only if it is newer |
| Tombstone | Deleted rows leave a marker, so an old change cannot bring them back |
| Backpressure | The reader pauses when the queue is full |
| Exponential backoff | Waits 1, 2, 4, 8, then 10 seconds between retries |
| Dead-letter queue | A Postgres table for changes that keep failing |

## Results

Measured on a Windows laptop with Postgres and Redis in Docker. The benchmark runs the reader directly on the laptop, not in its container. Redis saved every write to disk (`appendfsync always`).

| Setup | Events per second | Median delay | p95 delay |
|---|---|---|---|
| One write at a time, 100 ms idle wait | 119 | 59.8 ms | 117.9 ms |
| One write at a time, 10 ms idle wait | 124 | 14.4 ms | 22.5 ms |
| Batches of up to 100 | about 3,500 | 16.9 ms | 26.1 ms |

The last row is the middle value of three runs. The delay is the time from a committed insert to the row appearing in Redis.

The throughput test changes a different row each time, so it is close to the best case. Repeated changes to the same row are split into separate batches and will be slower.

**Crash test:** the reader is force-killed during inserts. Rows are then updated and deleted while it is down. After a restart, Redis matched Postgres for all 2,000 test rows.

## Run it

You need Docker Desktop.

```
docker compose up -d --build
```

Open http://localhost:8000. Add, change or delete a product and watch Redis follow.

The ports used are 5433 (Postgres), 6379 (Redis) and 8000 (dashboard).

### Copy existing rows

With the pipeline running:

```
docker compose exec pipeline python pipeline/snapshot.py
```

It only adds rows that are missing from Redis.

### Replay failed changes

Fix the cause of the failure first, then:

```
docker compose stop pipeline
docker compose run --rm pipeline python pipeline/replay.py
docker compose start pipeline
```

### Run the crash test and benchmark

This needs Python on your machine and adds thousands of test rows.

```
python -m pip install psycopg2-binary redis
docker compose stop pipeline
python tests/run.py
docker compose start pipeline
```

## Project structure

```
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
├── architecture.svg
├── db/init.sql          tables and publication
├── pipeline/
│   ├── reader.py        reads changes, queue, confirms progress
│   ├── decoder.py       turns pgoutput bytes into events
│   ├── sink.py          writes to Redis, retries, DLQ
│   ├── replay.py        replays the DLQ
│   └── snapshot.py      copies existing rows
├── dashboard/           api.py and index.html
└── tests/run.py         crash test and benchmark
```

## Future work

- Support multiple tables (it currently works with one `products` table)
- Add a standby pipeline that takes over if the main one stops
- Replay failed changes from the dashboard
- Send alerts when the replication slot falls behind
