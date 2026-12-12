"""Bulk-load synthetic usage data: `uv run python -m scripts.seed --events 5_000_000`.

All rows are generated server-side with generate_series, so the only thing crossing the wire
is SQL. The time window is cut into one 24 h slice per day; each slice is one transaction on
one loader connection, writes to at most two daily partitions and is inserted in primary-key
order, which keeps every btree insert near the right edge of a small, cached index.
"""

import argparse
import asyncio
import os
import time
from collections.abc import Awaitable, Callable
from datetime import timedelta

import asyncpg

TIME_ZONES = (
    # 40% Asia/Kolkata, 12% each of the rest; half-hour and 45-minute offsets on purpose.
    ["Asia/Kolkata"] * 10
    + ["UTC", "America/New_York", "Europe/London", "Asia/Kathmandu", "Australia/Adelaide"] * 3
)

DAY = timedelta(days=1)

EVENT_TYPES = (
    ("api_calls", "calls", "count", "API requests"),
    ("compute_seconds", "seconds", "sum", "CPU seconds"),
    ("storage_gb_hours", "GB-hours", "sum", "Storage held"),
    ("egress_mb", "MB", "sum", "Network egress"),
    ("ai_tokens", "tokens", "sum", "Model tokens"),
)

# $1 slice start, $2 slice end, $3 rows, $4 tenants. Event mix: 40% api_calls, 20% compute,
# 10% storage, 10% egress, 20% ai_tokens. random()^3 makes tenant 1 a whale (~10% of rows).
LOAD_SLICE = """
insert into usage_events (tenant_id, event_id, event_type, quantity, occurred_at, ingested_at)
select t, gen_random_uuid(), m,
       case m when 'api_calls'        then 1
              when 'compute_seconds'  then 1 + floor(random() * 300)::int
              when 'storage_gb_hours' then 1 + floor(random() * 100)::int
              when 'egress_mb'        then 1 + floor(random() * 1000)::int
              else                         1 + floor(random() * 4000)::int end,
       ts, ts
from (select 1 + floor($4 * power(random(), 3))::int as t,
             (array['api_calls','api_calls','api_calls','api_calls',
                    'compute_seconds','compute_seconds','storage_gb_hours','egress_mb',
                    'ai_tokens','ai_tokens'])[1 + floor(random() * 10)::int] as m,
             $1::timestamptz + random() * ($2::timestamptz - $1::timestamptz) as ts
      from generate_series(1, $3)) s
order by t, ts
"""

# Slices are 15-minute aligned, so no bucket spans two slices and plain inserts cannot collide.
ROLLUP_SLICE = """
insert into usage_rollup (tenant_id, bucket, event_type, shard, quantity, events)
select tenant_id, date_bin('15 minutes', occurred_at, '2000-01-01 00:00+00'), event_type, 0,
       sum(quantity), count(*)
from usage_events
where occurred_at >= $1 and occurred_at < $2
group by 1, 2, 3
"""


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="python -m scripts.seed", description=__doc__)
    p.add_argument("--events", type=int, default=50_000_000)
    p.add_argument("--tenants", type=int, default=1000)
    p.add_argument("--days", type=int, default=90)
    p.add_argument("--jobs", type=int, default=8, help="parallel loader connections")
    p.add_argument(
        "--database-url",
        default=os.environ.get("MIGRATION_DATABASE_URL"),
        help="schema owner / superuser URL (default: $MIGRATION_DATABASE_URL)",
    )
    p.add_argument("--truncate", action="store_true", help="wipe existing events first")
    args = p.parse_args()
    if not args.database_url:
        p.error("--database-url or MIGRATION_DATABASE_URL is required")
    if min(args.events, args.tenants, args.days, args.jobs) < 1:
        p.error("--events, --tenants, --days and --jobs must be positive")
    args.database_url = args.database_url.replace("+asyncpg", "")
    return args


async def timed(name: str, fn: Callable[[], Awaitable[object]], timings: dict[str, float]) -> None:
    start = time.perf_counter()
    print(f"-> {name}", flush=True)
    await fn()
    timings[name] = time.perf_counter() - start
    print(f"   {name}: {timings[name]:.1f}s", flush=True)


async def main() -> None:
    a = parse_args()
    timings: dict[str, float] = {}
    # usage_events uses FORCE row level security and has no owner policy: only a superuser
    # or BYPASSRLS role can bulk-load it. Loaders skip fsync waits; a crash means re-seed.
    pool = await asyncpg.create_pool(
        a.database_url,
        min_size=a.jobs,
        max_size=a.jobs,
        command_timeout=None,
        server_settings={"synchronous_commit": "off", "work_mem": "256MB", "timezone": "UTC"},
    )
    async with pool.acquire() as c:
        if not await c.fetchval(
            "select rolsuper or rolbypassrls from pg_roles where rolname = current_user"
        ):
            raise SystemExit("seed needs a superuser or BYPASSRLS role (RLS is forced)")
        if await c.fetchval("select exists (select from usage_events)"):
            if not a.truncate:
                raise SystemExit("usage_events already has rows; pass --truncate to replace")
            await c.execute("truncate usage_events, usage_rollup")
        end = await c.fetchval(
            "select date_bin('15 minutes', now() - interval '2 hours', '2000-01-01 00:00+00')"
        )

    slices = [(end - (i + 1) * DAY, end - i * DAY) for i in range(a.days)]
    base, extra = divmod(a.events, a.days)
    rows = [base + (i < extra) for i in range(a.days)]

    async def partitions() -> None:
        await pool.execute("select ensure_partitions($1, 3)", slices[-1][0])

    async def reference_data() -> None:
        await pool.executemany(
            "insert into event_types values ($1, $2, $3, $4) on conflict do nothing", EVENT_TYPES
        )
        # Tenant i authenticates with "test-key-<i>"; only its sha256 is stored.
        await pool.execute(
            """
            insert into tenants (tenant_id, name, time_zone, api_key_hash)
            select i, 'tenant-' || i, ($2::text[])[1 + i % cardinality($2::text[])],
                   sha256(convert_to('test-key-' || i, 'UTF8'))
            from generate_series(1, $1) i
            on conflict (tenant_id) do update
                set name = excluded.name, time_zone = excluded.time_zone,
                    api_key_hash = excluded.api_key_hash
            """,
            a.tenants,
            TIME_ZONES,
        )

    async def run_slices(sql: str, with_rows: bool) -> None:
        done = 0

        async def one(i: int) -> None:
            nonlocal done
            lo, hi = slices[i]
            args = (lo, hi, rows[i], a.tenants) if with_rows else (lo, hi)
            async with pool.acquire() as c, c.transaction():
                await c.execute(sql, *args)
            done += 1
            if done % max(1, a.days // 10) == 0 or done == a.days:
                print(f"   {done}/{a.days} slices", flush=True)

        await asyncio.gather(*(one(i) for i in range(a.days)))

    async def vacuum() -> None:
        # Per partition so the pool vacuums in parallel; freeze now so 50M rows never need an
        # anti-wraparound pass later. Parents last, for planner stats on the partitioned tables.
        parts = await pool.fetch(
            """
            select inhrelid::regclass::text as name from pg_inherits
            where inhparent in ('usage_events'::regclass, 'usage_rollup'::regclass)
            """
        )
        sem = asyncio.Semaphore(a.jobs)

        async def one(name: str) -> None:
            async with sem:
                await pool.execute(f'vacuum (freeze, analyze) "{name}"')

        await asyncio.gather(*(one(r["name"]) for r in parts))
        await pool.execute("analyze usage_events, usage_rollup, tenants, event_types")

    print(f"seeding {a.events:,} events, {a.tenants} tenants, {a.days} days, {a.jobs} jobs")
    total = time.perf_counter()
    await timed("partitions", partitions, timings)
    await timed("tenants + event_types", reference_data, timings)
    await timed("load usage_events", lambda: run_slices(LOAD_SLICE, True), timings)
    await timed("build usage_rollup", lambda: run_slices(ROLLUP_SLICE, False), timings)
    await timed("vacuum (freeze, analyze)", vacuum, timings)

    stats = await pool.fetchrow(
        """
        select (select count(*) from usage_events) as raw_rows,
               (select coalesce(sum(events), 0) from usage_rollup) as rollup_events,
               (select count(*) from usage_rollup) as rollup_rows,
               (select count(*) from usage_events where tenant_id = 1) as whale_rows,
               (select sum(pg_total_relation_size(relid)) from pg_partition_tree('usage_events'))
                   as raw_bytes,
               (select sum(pg_total_relation_size(relid)) from pg_partition_tree('usage_rollup'))
                   as rollup_bytes
        """
    )
    await pool.close()
    gib = 1024**3
    print(f"total: {time.perf_counter() - total:.1f}s")
    print(
        f"usage_events: {stats['raw_rows']:,} rows, {stats['raw_bytes'] / gib:.2f} GiB"
        f" (tenant 1: {stats['whale_rows'] / max(1, stats['raw_rows']):.1%})"
    )
    print(f"usage_rollup: {stats['rollup_rows']:,} rows, {stats['rollup_bytes'] / gib:.2f} GiB")
    # Self-check: every requested row landed and the rollup accounts for each one exactly once.
    if not stats["raw_rows"] == stats["rollup_events"] == a.events:
        raise SystemExit(f"count mismatch: requested {a.events:,}, got {dict(stats)}")


if __name__ == "__main__":
    asyncio.run(main())
