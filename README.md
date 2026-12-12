# multi-tenant-saas-events

An immutable, multi-tenant usage-events store. Tenants send usage events through Kafka; each event
lands in Postgres exactly once; tenants read only their own usage through a FastAPI read API.

## Architecture

```mermaid
flowchart LR
    P[Tenant services<br/>producers] -->|usage events<br/>key = tenant_id| K[(Kafka<br/>usage-events<br/>12 partitions)]
    K --> C1[ingest consumer 1]
    K --> C2[ingest consumer 2]
    K --> C3[ingest consumer 3]
    K -.->|bad messages| DLQ[(usage-events-dlq)]
    C1 & C2 & C3 --> PBW[PgBouncer<br/>primary]
    PBW --> PG[(Postgres primary<br/>usage_events · daily partitions<br/>usage_rollup · 15-min buckets<br/>ingest_watermarks)]
    PG ==>|async streaming<br/>replication| R[(Postgres replica<br/>read-only)]
    T[Tenant clients] -->|X-API-Key| LB[nginx]
    LB --> A1[API replica 1]
    LB --> A2[API replica 2]
    A1 & A2 --> PBR[PgBouncer<br/>replica] --> R
    M[migrate job<br/>alembic] -.-> PG
```

Writes and reads never share a database node: consumers write to the primary, the API reads
from the replica. Row-level security limits every API query to the caller's tenant.

### Write path (exactly once)

```mermaid
sequenceDiagram
    autonumber
    participant Pr as Producer
    participant K as Kafka
    participant C as Ingest consumer
    participant DB as Postgres primary
    Pr->>K: event {event_id, tenant_id, event_type, quantity, occurred_at}
    C->>K: poll batch (auto-commit off)
    C->>C: validate, invalid → DLQ
    C->>DB: BEGIN
    C->>DB: insert usage_events ... ON CONFLICT DO NOTHING RETURNING
    Note over C,DB: only rows actually inserted come back,<br/>so duplicates add nothing
    C->>DB: upsert usage_rollup (15-min bucket) sorted by key
    C->>DB: upsert ingest_watermarks = greatest(old, max occurred_at)
    C->>DB: COMMIT
    C->>K: commit offsets
    Note over C,K: crash before this step → batch redelivered,<br/>primary key absorbs it
```

### Read path

```mermaid
sequenceDiagram
    autonumber
    participant T as Tenant client
    participant LB as nginx
    participant A as API replica
    participant R as Postgres replica
    T->>LB: GET /v1/usage?from&to (X-API-Key)
    LB->>A: round-robin
    A->>A: sha256(key) → tenant (60 s cache)
    alt unknown key
        A-->>T: 401
    end
    A->>R: BEGIN, set app.tenant_id and statement_timeout
    A->>R: sum usage_rollup by day in tenant time zone
    A->>R: min(watermark) as as_of
    A->>R: COMMIT
    A-->>T: 200 {buckets, as_of}
    Note over A,T: timeout → 503 with Retry-After
```

## Quick start

One command starts the whole stack (Postgres primary + replica, PgBouncer, Kafka, migrations,
3 ingest consumers, 2 API replicas behind nginx):

```sh
make up
```

Then load the dataset and run the load tests:

```sh
make seed                              # 50M events, 1,000 tenants, 90 days (~7 min)
curl -H 'X-API-Key: test-key-1' 'localhost:8000/v1/usage?from=2026-12-01&to=2026-12-07'
make loadtest-steady DURATION=5m       # writes + reads, then a consistency check
```

Needs Docker with ~7 GB memory and **~25 GB free disk**: the primary and the replica each hold
a full copy of the 50M-event dataset (~11 GB). For a smaller run: `make seed EVENTS=5000000`.

## Key decisions

| Decision | Choice | Why |
|---|---|---|
| Tenant isolation | Shared tables + Postgres row-level security (`FORCE`), tenant set per transaction | One schema per tenant does not scale to thousands of tenants; RLS fails closed (no tenant set → no rows) |
| Write path | Kafka → consumers → Postgres, not HTTP → Postgres | Absorbs bursts; a slow database delays freshness instead of failing writes |
| Exactly-once | Primary key `(tenant_id, occurred_at, event_id)` + `on conflict do nothing`; Kafka offsets committed after the DB commit | Redelivery or a full replay changes nothing |
| Fast reads | 15-minute UTC rollup updated in the same transaction as the raw insert, only for rows actually inserted | Reads scan thousands of rollup rows, not millions of events; rollup can never drift from raw |
| Time zones | Store UTC buckets, cut into the tenant's local days at read time | 15 min divides every real UTC offset (+05:30, +05:45) |
| Concurrency | READ COMMITTED; rollup upserts sorted by key; one consumer per partition; optional rollup shards for whales | No deadlocks; whale hot rows can be spread |
| Read scaling | Reads on a streaming replica, writes on the primary, PgBouncer (transaction pooling) in front of each | Reads never compete with ingest; connections stay bounded |
| Partitioning | Daily `usage_events`, monthly `usage_rollup`, created ahead by `ensure_partitions()` | Pruning on time ranges; old data drops as a partition, not a delete |
| Freshness | Each response carries `as_of` (oldest consumer watermark) | Callers know how current the numbers are |
| Guards | `statement_timeout` per request (→ 503), 366-day range cap, API-key cache (60 s) | One heavy query cannot starve others |

## Numbers measured

All on a MacBook (Apple M2 Pro), Docker Desktop VM with 10 CPUs / 8 GB.

| What | Result |
|---|---|
| Seed 50M events (Postgres 17, 8 loaders) | **7.1 min**: load 161 s, rollup 108 s, vacuum 98 s |
| Dataset size at 50M | `usage_events` 7.07 GiB, `usage_rollup` 3.60 GiB (21.1M rows) |
| Seed 5M events | 23.4 s |
| Load order | Primary-key order 6.7 s vs random order 10.8 s for 5M rows |
| Kafka producer rate | 1,199 ev/s at a 1,200 target; 4,994 ev/s at 5,000; 0 errors |
| Rollup vs raw consistency at 50M | 0 drift (check takes 43 s); a deliberate +1 change is caught |
| End-to-end on the full stack | Same event sent twice → stored once; visible on the replica and through the API; correct IST day |
| Tests | 53 passing (unit + integration against real Postgres, including cross-tenant isolation) |
| Read latency under load (k6) | **Not yet measured on the full stack** – run `make loadtest-reads`; targets below |

## How we know it's fast

- **By design:** every read hits the rollup by primary-key range `(tenant_id, bucket)`, so a
  90-day query reads at most ~8,640 buckets per event type, whatever the tenant's event count.
  Raw events are only read through keyset pagination (no `OFFSET`).
- **By measurement:** the k6 suite has hard thresholds and fails the run if they are missed:
  p99 < 50 ms for 7- and 30-day windows, < 150 ms for 90-day windows and for non-whale tenants
  while the whale is busy, error rate < 0.1%. Results go to `loadtest/results/`.
- **Under write load:** `loadtest-steady` (116 ev/s) and `loadtest-peak` (1,200 ev/s) run reads
  at the same time, then wait for consumer lag to drain and check rollup = raw.
- **Correctness under replay:** `loadtest-replay` rewinds the consumer group one hour and
  fails if any total changes.

## What breaks first at 10× (500M events, ~12k ev/s peak)

1. **Single-node storage and memory.** ~70 GB raw + ~36 GB rollup per copy. The rollup no
   longer fits in memory, so 90-day reads go to disk and p99 climbs first. Fix: add hourly and
   daily rollup tiers for long windows, and a retention policy that drops old raw partitions.
2. **Primary write throughput (WAL and fsync).** One primary takes every insert and rollup
   upsert. Fix: bigger batches, then shard by tenant (e.g. Citus) so writes spread across nodes.
3. **Ingest parallelism.** Consumers are capped by 12 partitions. Fix: more partitions (keyed
   by tenant, whales split with `ROLLUP_SHARDS`).
4. **Replica lag.** One async replica replays every write; under peak `as_of` falls behind.
   Fix: more replicas, or read the newest bucket from the primary.
5. **Single Kafka broker.** No redundancy. Fix: a 3-broker cluster with replication factor 3.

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

Everything here runs against the compose stack (`make up`). Make targets read their knobs from the environment or the command line,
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
