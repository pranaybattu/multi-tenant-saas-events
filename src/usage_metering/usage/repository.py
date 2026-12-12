"""SQL for the read API. Every function takes a connection from `tenant_transaction`, so RLS
already limits rows to one tenant; the explicit `tenant_id = :tenant_id` is still there
because it lets the planner use the primary key as a range scan instead of filtering."""

from collections.abc import Sequence
from datetime import datetime
from uuid import UUID

from sqlalchemy import Row, text
from sqlalchemy.ext.asyncio import AsyncConnection

# date_trunc with a zone name cuts the 15-minute UTC buckets at the tenant's local
# day/hour boundaries, including across DST changes.
_SUMMARY = text(
    "select date_trunc(:grain, bucket, :tz) as start, event_type,"
    " sum(quantity)::bigint as quantity, sum(events)::bigint as events"
    " from usage_rollup"
    " where tenant_id = :tenant_id and bucket >= :start and bucket < :end"
    " and (cast(:event_type as text) is null or event_type = :event_type)"
    " group by 1, 2 order by 1, 2"
)

_AS_OF = text("select min(watermark) from ingest_watermarks")

_EVENTS = (
    "select event_id, event_type, quantity, occurred_at from usage_events"
    " where tenant_id = :tenant_id and occurred_at >= :start and occurred_at < :end"
    " and (cast(:event_type as text) is null or event_type = :event_type)"
)
_ORDER = " order by occurred_at, event_id limit :limit"
# Row comparison matches the (tenant_id, occurred_at, event_id) primary key, so each page
# starts with an index seek rather than rescanning everything before the cursor.
_EVENTS_FIRST = text(_EVENTS + _ORDER)
_EVENTS_AFTER = text(_EVENTS + " and (occurred_at, event_id) > (:after_at, :after_id)" + _ORDER)


async def usage_summary(
    conn: AsyncConnection,
    *,
    tenant_id: int,
    time_zone: str,
    granularity: str,
    start: datetime,
    end: datetime,
    event_type: str | None,
) -> Sequence[Row[datetime, str, int, int]]:
    result = await conn.execute(
        _SUMMARY,
        {
            "grain": granularity,
            "tz": time_zone,
            "tenant_id": tenant_id,
            "start": start,
            "end": end,
            "event_type": event_type,
        },
    )
    return result.all()


async def as_of(conn: AsyncConnection) -> datetime | None:
    value: datetime | None = await conn.scalar(_AS_OF)
    return value


async def events_page(
    conn: AsyncConnection,
    *,
    tenant_id: int,
    start: datetime,
    end: datetime,
    event_type: str | None,
    after: tuple[datetime, UUID] | None,
    limit: int,
) -> Sequence[Row[UUID, str, int, datetime]]:
    params: dict[str, object] = {
        "tenant_id": tenant_id,
        "start": start,
        "end": end,
        "event_type": event_type,
        "limit": limit,
    }
    if after is None:
        result = await conn.execute(_EVENTS_FIRST, params)
    else:
        params["after_at"], params["after_id"] = after
        result = await conn.execute(_EVENTS_AFTER, params)
    return result.all()
