#!/bin/bash
# Async streaming replica: clone the primary on first start, then run as a hot standby.
set -euo pipefail

if [ ! -s "$PGDATA/PG_VERSION" ]; then
  mkdir -p "$PGDATA" && chown postgres:postgres "$PGDATA" && chmod 700 "$PGDATA"
  until pg_isready -h postgres-primary -U replicator -d postgres -q; do
    echo "waiting for postgres-primary"; sleep 1
  done
  # -R writes standby.signal and primary_conninfo (postgresql.auto.conf).
  PGPASSWORD="$REPLICATION_PASSWORD" gosu postgres pg_basebackup \
    -h postgres-primary -U replicator -D "$PGDATA" -R -X stream --checkpoint=fast -P
fi

exec docker-entrypoint.sh "$@"
