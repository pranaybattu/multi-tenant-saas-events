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

The ingest consumers are behind the `ingest` profile until the consumer is implemented:
`docker compose --profile ingest up -d` starts three of them.
