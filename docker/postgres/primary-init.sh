#!/bin/bash
# Runs once, on an empty data volume (docker-entrypoint-initdb.d). POSTGRES_DB=usage is created
# by the image. Group roles are also created by migration 0001 with `if not exists`, so the
# order does not matter.
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  -v repl_pw="$REPLICATION_PASSWORD" -v api_pw="$API_DB_PASSWORD" -v ingest_pw="$INGEST_DB_PASSWORD" <<'SQL'
select 'create role usage_api nologin' where not exists (select from pg_roles where rolname = 'usage_api') \gexec
select 'create role usage_ingest nologin' where not exists (select from pg_roles where rolname = 'usage_ingest') \gexec
create role replicator with replication login password :'repl_pw';
create role api login password :'api_pw' in role usage_api;
create role ingest login password :'ingest_pw' in role usage_ingest;
SQL

# The image's pg_hba only matches database "all", which excludes replication connections.
echo "host replication replicator all scram-sha-256" >> "$PGDATA/pg_hba.conf"
