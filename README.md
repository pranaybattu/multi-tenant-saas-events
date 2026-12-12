# multi-tenant-saas-events

An immutable, multi-tenant usage-events store: events arrive from Kafka, land in Postgres once, and tenants read their own usage through a FastAPI read API.

## Running locally

Prerequisites: Docker Desktop (or Docker Engine) with Compose v2, ~7 GB of memory for Docker, and `make`.

```sh
make up      # build the image, start everything, wait until healthy
make ps      # status; `migrate` and `kafka-init` show "Exited (0)" when done
make logs    # follow logs
make psql    # psql into the primary as the schema owner
make down    # stop; data volumes are kept
make nuke    # stop and DELETE all data (Postgres and Kafka volumes), no prompt
```

`make up` starts a Postgres 17 primary with an async streaming replica, a PgBouncer
(transaction pooling) in front of each, single-broker Kafka (KRaft) with the `usage-events`
(12 partitions) and `usage-events-dlq` (3) topics, runs `alembic upgrade head`, then starts two
API containers behind nginx.

| What | From the host | Inside the compose network |
|------|---------------|----------------------------|
| Read API (nginx, round-robin) | http://localhost:8000 (`/healthz`, `/readyz`, `/docs`) | `lb:8000` |
| Postgres primary | `localhost:5432` | `postgres-primary:5432` |
| Postgres replica (read-only) | `localhost:5433` | `postgres-replica:5432` |
| PgBouncer → primary | `localhost:6432` | `pgbouncer-primary:5432` |
| PgBouncer → replica | `localhost:6433` | `pgbouncer-replica:5432` |
| Kafka | `localhost:9092` | `kafka:19092` |

Database `usage`. Users and their dev-only default passwords: `postgres`/`postgres` (schema
owner, migrations), `api`/`api` and `ingest`/`ingest` (services, via PgBouncer),
`replicator`/`replicator` (replication). **These are for local use only.** Override them, or any
host port (`POSTGRES_PRIMARY_PORT`, `POSTGRES_REPLICA_PORT`, `PGBOUNCER_PRIMARY_PORT`,
`PGBOUNCER_REPLICA_PORT`, `KAFKA_PORT`, `API_PORT`), in a `.env` file next to `compose.yaml`.
Passwords are applied when the data volumes are first created, so run `make nuke` after
changing them.

```sh
psql postgresql://api:api@localhost:6432/usage            # as the API, through PgBouncer
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --describe
```

The values in `.env.example` point a process on the host at this stack (`uv run fastapi dev ...`).

Scaling: `docker compose up -d --scale api=3` (nginx picks up new containers within seconds).

Three ingest consumers start with the stack; `--scale ingest=N` changes that (up to the 12 topic partitions).

## Seeding and load testing

Everything here runs against the compose stack (`docker compose up -d`, plus `--profile ingest`
for the consumers). Make targets read their knobs from the environment or the command line,
e.g. `make loadtest-steady DURATION=2m`. Results land in `loadtest/results/` (gitignored).

### Seed 50M events

```sh
make seed                                  # 50M events, 1,000 tenants, 90 days, 8 loaders
make seed EVENTS=5000000 SEED_ARGS=--truncate
uv run python -m scripts.seed --help       # same thing without make
```

The seeder needs a superuser or `BYPASSRLS` URL (`MIGRATION_DATABASE_URL`, default the compose
primary `postgres@localhost:5432/usage`) because row-level security is forced on the event
tables. It refuses to run if `usage_events` has rows unless given `--truncate`.

What it creates: tenants `1..N` with API key `test-key-<i>` (stored as its sha256) and time
zones 40% Asia/Kolkata, 12% each UTC, America/New_York, Europe/London, Asia/Kathmandu,
Australia/Adelaide; the five event types `api_calls` (count), `compute_seconds`,
`storage_gb_hours`, `egress_mb`, `ai_tokens` (sum); events over the last `DAYS` ending two
hours ago, with tenant `1 + floor(N * random()^3)`, so tenant 1 is a whale with ~10% of rows.
Rows are generated in Postgres (`generate_series`), one transaction per 24 h slice, in primary-key
order; then `usage_rollup` (15-minute buckets, shard 0) is built from raw per slice; then every
partition is `vacuum (freeze, analyze)`d. It finishes by asserting raw count = rollup
`sum(events)` = `EVENTS`.

Measured on Docker Desktop (macOS, VM with 10 CPUs / 8 GB), `postgres:17` with
`shared_buffers=1GB max_wal_size=8GB`, 8 loaders:

| phase                    | 5M events | 50M events |
|--------------------------|----------:|-----------:|
| load `usage_events`      |     6.7 s |    160.7 s |
| build `usage_rollup`     |     8.1 s |    108.1 s |
| vacuum (freeze, analyze) |     7.2 s |     97.9 s |
| **total**                | **23.4 s**| **427.6 s (7.1 min)** |
| `usage_events` size      |  0.75 GiB |   7.07 GiB (50.0M rows) |
| `usage_rollup` size      |  0.70 GiB |   3.60 GiB (21.1M rows) |

Scaling is worse than linear (5M x 10 would be ~4 min) because at 50M the indexes and heap no
longer fit in memory. Loading in primary-key order per slice matters: the prototype's
random-time inserts took 10.8 s for 5M rows against 6.7 s here.

### Load tests

| target | what it does | knobs (defaults) |
|---|---|---|
| `make loadtest-reads` | k6 reads only | `READ_RATE=200 DURATION=5m` |
| `make loadtest-steady` | producer + reads, then lag drain and consistency check | `RATE=116 DURATION=30m` |
| `make loadtest-peak` | same at peak rate | `RATE=1200 DURATION=15m` |
| `make loadtest-whale` | tenant 1's events held, then released as one burst | `BACKLOG=1h CATCHUP=30m LAG_OK=500` |
| `make loadtest-replay` | rewind the consumer group and re-consume | `REWIND=PT1H` |
| `make loadtest-check` | raw vs rollup per tenant and UTC day | |

Common knobs: `BASE_URL` (`http://host.docker.internal:8000`), `TENANTS` (1000),
`WHALE_SHARE` (0.2 of reads), `KAFKA_BOOTSTRAP_SERVERS` (`localhost:9092`), `COMPOSE`
(`docker compose`). Smoke-test the kit in a few minutes with
`make loadtest-steady DURATION=1m` and `make loadtest-whale BACKLOG=1m CATCHUP=2m`.

- **Reads** (`loadtest/k6/reads.js`, run in the `grafana/k6` image): constant arrival rate;
  60% 7-day, 30% 30-day, 10% 90-day `/v1/usage` windows, 5% `/v1/events` first pages; 20% of
  requests from tenant 1. Requests are tagged `window` (7d/30d/90d/events) and `tenant`
  (whale/other). Thresholds: p99 < 50 ms for 7d and 30d, < 150 ms for 90d and for all
  non-whale requests, errors < 0.1%. k6 exits non-zero when one fails; the summary
  (`*-k6.txt`, `*-k6.json`) has p50/p95/p99 per tag.
- **Writes** (`loadtest/producer.py`): aiokafka at `--rate` events/s, same tenant skew as the
  seeder, `--duplicate-share` resends earlier messages byte-for-byte (dedup must absorb them),
  `--late-share` backdates `occurred_at` up to 2 days. Every 5 s it prints the achieved rate.
- **Whale backlog**: the producer withholds tenant 1's events for `BACKLOG`, then releases them
  at once while steady traffic and reads continue. That is exactly what the consumer sees when
  the whale's partition comes back after an outage, without needing a per-tenant pause in the
  consumer. Read `*-lag.txt` for the catch-up time (until lag < `LAG_OK`) and the k6
  `tenant:other` p99 for isolation.
- **Replay**: snapshots totals, stops `ingest`, resets the group with
  `kafka-consumer-groups.sh --reset-offsets --by-duration PT1H`, restarts it, waits for lag 0,
  and fails if `count(*)` of `usage_events` or `sum(events)` of `usage_rollup` changed, or if
  any tenant-day's rollup differs from raw.
- `loadtest/check_consistency.py [--snapshot F | --compare F]` and `loadtest/lag.py
  [--until-lag N]` can be run on their own. The consistency check scans all events (~45 s at
  50M).
