"""Write one consumed batch to Postgres: raw events, their rollup, and the watermarks.

Everything happens in ONE transaction, and the rollup only counts rows the raw insert
actually returned. So a redelivered batch (crash between DB commit and Kafka commit) hits the
primary key, returns nothing, and leaves the rollup untouched: exactly-once in effect.

Batches span many tenants, so this runs as usage_ingest on a plain write transaction, not a
tenant-scoped one; the RLS policies for that role are deliberately permissive (migration 0001).
"""

import logging
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from usage_metering.ingest.schemas import UsageEvent

log = logging.getLogger(__name__)

_INSERT_EVENTS = text(
    "insert into usage_events (tenant_id, event_id, event_type, quantity, occurred_at)"
    " select * from unnest("
    "  cast(:tenant_ids as int[]), cast(:event_ids as uuid[]), cast(:event_types as text[]),"
    "  cast(:quantities as bigint[]), cast(:occurred_ats as timestamptz[]))"
    " on conflict do nothing"
    " returning tenant_id, event_type, quantity, occurred_at"
)

# unnest keeps array order, so rows are upserted (and locked) in the order we sorted them.
_UPSERT_ROLLUP = text(
    "insert into usage_rollup (tenant_id, bucket, event_type, shard, quantity, events)"
    " select * from unnest("
    "  cast(:tenant_ids as int[]), cast(:buckets as timestamptz[]),"
    "  cast(:event_types as text[]), cast(:shards as smallint[]),"
    "  cast(:quantities as bigint[]), cast(:events as bigint[]))"
    " on conflict (tenant_id, bucket, event_type, shard) do update set"
    "  quantity = usage_rollup.quantity + excluded.quantity,"
    "  events = usage_rollup.events + excluded.events"
)

# greatest(): a rebalance can hand a partition back to a consumer holding an older batch.
_UPSERT_WATERMARKS = text(
    "insert into ingest_watermarks (topic, partition, watermark)"
    " select :topic, * from unnest(cast(:partitions as int[]), cast(:watermarks as timestamptz[]))"
    " on conflict (topic, partition) do update set"
    "  watermark = greatest(ingest_watermarks.watermark, excluded.watermark),"
    "  updated_at = now()"
)

_ENSURE_PARTITIONS = text("select ensure_partitions(:from_ts)")

RollupKey = tuple[int, datetime, str, int]  # the usage_rollup primary key


@dataclass(frozen=True, slots=True)
class RollupRow:
    tenant_id: int
    bucket: datetime
    event_type: str
    shard: int
    quantity: int
    events: int


def bucket_floor(ts: datetime) -> datetime:
    """15-minute UTC floor; same result as `date_bin('15 minutes', ts, '2000-01-01 00:00+00')`."""
    utc = ts.astimezone(UTC)
    return utc.replace(minute=utc.minute - utc.minute % 15, second=0, microsecond=0)


def aggregate_rollup(
    inserted: Iterable[tuple[int, str, int, datetime, int]],
) -> list[RollupRow]:
    """Sum (tenant_id, event_type, quantity, occurred_at, shard) rows into rollup rows.

    Sorted by the primary key so every consumer takes row locks in the same order; two
    consumers touching the same rows then queue instead of deadlocking.
    """
    sums: dict[RollupKey, list[int]] = defaultdict(lambda: [0, 0])
    for tenant_id, event_type, quantity, occurred_at, shard in inserted:
        acc = sums[(tenant_id, bucket_floor(occurred_at), event_type, shard)]
        acc[0] += quantity
        acc[1] += 1
    return [RollupRow(*key, quantity=q, events=n) for key, (q, n) in sorted(sums.items())]


def is_missing_partition(exc: DBAPIError) -> bool:
    return 'no partition of relation "usage_' in str(exc.orig)


async def ensure_partitions(engine: AsyncEngine, from_ts: datetime | None = None) -> None:
    """Create any missing partitions from `from_ts` (default now) to a few days ahead."""
    async with engine.begin() as conn:
        await conn.execute(_ENSURE_PARTITIONS, {"from_ts": from_ts or datetime.now(UTC)})


async def write_batch(
    engine: AsyncEngine,
    topic: str,
    events_by_partition: Mapping[int, Sequence[UsageEvent]],
    rollup_shards: int,
) -> int:
    """Write the batch atomically and return how many events were new.

    If a timestamp has no partition yet (late events), create partitions from the batch's
    oldest event and retry once. The caller keeps events too old for that out of the batch.
    """
    try:
        return await _write(engine, topic, events_by_partition, rollup_shards)
    except DBAPIError as exc:
        if not is_missing_partition(exc):
            raise
    oldest = min(e.occurred_at for events in events_by_partition.values() for e in events)
    log.info("creating partitions from %s for late events", oldest.isoformat())
    await ensure_partitions(engine, oldest)
    return await _write(engine, topic, events_by_partition, rollup_shards)


async def _write(
    engine: AsyncEngine,
    topic: str,
    events_by_partition: Mapping[int, Sequence[UsageEvent]],
    rollup_shards: int,
) -> int:
    inserted: list[tuple[int, str, int, datetime, int]] = []
    async with engine.begin() as conn:
        # One insert per Kafka partition, because the rollup shard is derived from it.
        for partition, events in sorted(events_by_partition.items()):
            shard = partition % rollup_shards
            rows = await _insert_events(conn, events)
            inserted.extend((t, et, q, ts, shard) for t, et, q, ts in rows)

        rollup = aggregate_rollup(inserted)
        if rollup:
            await conn.execute(
                _UPSERT_ROLLUP,
                {
                    "tenant_ids": [r.tenant_id for r in rollup],
                    "buckets": [r.bucket for r in rollup],
                    "event_types": [r.event_type for r in rollup],
                    "shards": [r.shard for r in rollup],
                    "quantities": [r.quantity for r in rollup],
                    "events": [r.events for r in rollup],
                },
            )

        watermarks = {
            p: max(e.occurred_at for e in events)
            for p, events in sorted(events_by_partition.items())
            if events
        }
        if watermarks:
            await conn.execute(
                _UPSERT_WATERMARKS,
                {
                    "topic": topic,
                    "partitions": list(watermarks),
                    "watermarks": list(watermarks.values()),
                },
            )
    return len(inserted)


async def _insert_events(
    conn: AsyncConnection, events: Sequence[UsageEvent]
) -> list[tuple[int, str, int, datetime]]:
    if not events:
        return []
    result = await conn.execute(
        _INSERT_EVENTS,
        {
            "tenant_ids": [e.tenant_id for e in events],
            "event_ids": [e.event_id for e in events],
            "event_types": [e.event_type for e in events],
            "quantities": [e.quantity for e in events],
            "occurred_ats": [e.occurred_at for e in events],
        },
    )
    return [(r.tenant_id, r.event_type, r.quantity, r.occurred_at) for r in result]
