"""Initial schema: tables, partitions, roles and row-level security.

Design notes (see the RFC):
- usage_events is the immutable raw log. Its primary key doubles as the dedup key, and the
  partition key (occurred_at) must be part of it, which is why upstream keeps occurred_at
  stable on redelivery.
- usage_rollup stores 15-minute UTC buckets. Every real UTC offset is a multiple of
  15 minutes, so the read API can cut buckets into any tenant's local days exactly.
- `shard` spreads a hot tenant's upserts over several rows so concurrent consumers do not
  queue on one row lock. Reads simply sum over it.

Revision ID: 0001
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0001"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


UPGRADE: tuple[str, ...] = (
    """
    create table tenants (
        tenant_id    int primary key,
        name         text not null,
        time_zone    text not null default 'UTC',  -- IANA name, validated by the API on write
        api_key_hash bytea not null unique         -- sha256 of the key; the raw key is never stored
    );
    """,
    """
    create table event_types (
        event_type  text primary key check (event_type ~ '^[a-z0-9_.]{1,64}$'),
        unit        text not null,
        aggregation text not null check (aggregation in ('count', 'sum')),
        description text not null default ''
    );
    """,
    """
    create table usage_events (
        tenant_id   int         not null,
        event_id    uuid        not null,
        event_type  text        not null,
        quantity    bigint      not null check (quantity >= 0),
        occurred_at timestamptz not null,
        ingested_at timestamptz not null default now(),
        primary key (tenant_id, occurred_at, event_id)
    ) partition by range (occurred_at);
    """,
    """
    -- fillfactor 70 leaves room on each page so the constant += updates stay HOT
    -- (heap-only tuples: no index writes per update).
    create table usage_rollup (
        tenant_id  int         not null,
        bucket     timestamptz not null,
        event_type text        not null,
        shard      smallint    not null default 0,
        quantity   bigint      not null,
        events     bigint      not null,
        primary key (tenant_id, bucket, event_type, shard)
    ) partition by range (bucket);
    """,
    """
    -- Creates daily usage_events partitions and monthly usage_rollup partitions covering
    -- [from_ts, now() + days_ahead). Idempotent; run at startup and periodically.
    create function ensure_partitions(
        from_ts timestamptz default now(), days_ahead int default 3
    ) returns void language plpgsql set timezone = 'UTC' as $$
    declare
        d timestamptz := date_trunc('day', from_ts);
        m timestamptz := date_trunc('month', from_ts);
        until timestamptz := now() + make_interval(days => days_ahead);
    begin
        while d < until loop
            execute format(
                'create table if not exists %I partition of usage_events'
                ' for values from (%L) to (%L)',
                'usage_events_' || to_char(d, 'YYYYMMDD'), d, d + interval '1 day');
            d := d + interval '1 day';
        end loop;
        while m < until loop
            execute format(
                'create table if not exists %I partition of usage_rollup'
                ' for values from (%L) to (%L) with (fillfactor = 70)',
                'usage_rollup_' || to_char(m, 'YYYYMM'), m, m + interval '1 month');
            m := m + interval '1 month';
        end loop;
    end $$;
    """,
    """
    select ensure_partitions();
    """,
    """
    -- Group roles. Login users (one per service) are created by deployment and granted one of
    -- these; passwords never live in migrations.
    do $$ begin
        if not exists (select from pg_roles where rolname = 'usage_api') then
            create role usage_api nologin;
        end if;
        if not exists (select from pg_roles where rolname = 'usage_ingest') then
            create role usage_ingest nologin;
        end if;
    end $$;
    """,
    """
    grant usage on schema public to usage_api, usage_ingest;
    """,
    """
    grant select on tenants, event_types, usage_events, usage_rollup to usage_api;
    """,
    """
    grant select on event_types to usage_ingest;
    """,
    """
    grant insert on usage_events to usage_ingest;
    """,
    """
    -- select is needed by ON CONFLICT DO UPDATE.
    grant select, insert, update on usage_rollup to usage_ingest;
    """,
    """
    grant execute on function ensure_partitions(timestamptz, int) to usage_ingest;
    """,
    """
    -- FORCE makes RLS apply to the table owner too, so a misconfigured service cannot bypass it.
    alter table usage_events enable row level security;
    """,
    """
    alter table usage_events force row level security;
    """,
    """
    alter table usage_rollup enable row level security;
    """,
    """
    alter table usage_rollup force row level security;
    """,
    """
    -- Tenants see only their own rows. With app.tenant_id unset the setting is NULL and the
    -- policy matches nothing: a forgotten scope fails closed (empty), never open.
    create policy tenant_read on usage_events for select to usage_api
        using (tenant_id = nullif(current_setting('app.tenant_id', true), '')::int);
    """,
    """
    create policy tenant_read on usage_rollup for select to usage_api
        using (tenant_id = nullif(current_setting('app.tenant_id', true), '')::int);
    """,
    """
    -- Ingest writes batches that span many tenants; tenant_id is trusted from upstream.
    create policy ingest_write on usage_events for insert to usage_ingest with check (true);
    """,
    """
    create policy ingest_all on usage_rollup for all to usage_ingest
        using (true) with check (true);
    """,
)


def upgrade() -> None:
    # asyncpg runs one statement per call, so the schema is a list of statements.
    for statement in UPGRADE:
        op.execute(statement)


def downgrade() -> None:
    op.execute("drop table usage_rollup, usage_events, event_types, tenants")
    op.execute("drop function ensure_partitions(timestamptz, int)")
