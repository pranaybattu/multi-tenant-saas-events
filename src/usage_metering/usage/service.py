"""Business rules for usage reads: local-calendar windows, cursors, one short transaction
per request.

Each request is a single read-only transaction on the read engine. The summary is one
statement, so READ COMMITTED gives a consistent answer without a stricter isolation level.
"""

import base64
import binascii
from datetime import UTC, date, datetime, time, timedelta
from uuid import UUID
from zoneinfo import ZoneInfo

from fastapi import HTTPException, status

from usage_metering.db.engine import Database
from usage_metering.db.session import tenant_transaction
from usage_metering.tenants.schemas import Tenant
from usage_metering.usage import repository
from usage_metering.usage.schemas import (
    EventItem,
    EventsPage,
    EventsQuery,
    UsageBucket,
    UsageQuery,
    UsageResponse,
)


def local_window(first: date, last: date, time_zone: str) -> tuple[datetime, datetime]:
    """[start of `first`, start of the day after `last`) in `time_zone`, as UTC instants."""
    tz = ZoneInfo(time_zone)
    start = datetime.combine(first, time(), tzinfo=tz)
    end = datetime.combine(last + timedelta(days=1), time(), tzinfo=tz)
    return start.astimezone(UTC), end.astimezone(UTC)


def encode_cursor(occurred_at: datetime, event_id: UUID) -> str:
    raw = f"{occurred_at.isoformat()}|{event_id}".encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def decode_cursor(cursor: str) -> tuple[datetime, UUID]:
    """Inverse of `encode_cursor`. Anything else is a client error, not a server error."""
    try:
        raw = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)).decode()
        at, event_id = raw.split("|")
        occurred_at = datetime.fromisoformat(at)
        if occurred_at.tzinfo is None:
            raise ValueError("naive timestamp")
        return occurred_at, UUID(event_id)
    except (binascii.Error, UnicodeDecodeError, ValueError) as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, detail="invalid cursor"
        ) from exc


async def get_usage(
    db: Database, tenant: Tenant, query: UsageQuery, statement_timeout_ms: int
) -> UsageResponse:
    start, end = local_window(query.from_, query.to, tenant.time_zone)
    async with tenant_transaction(db.read, tenant.tenant_id, statement_timeout_ms) as conn:
        rows = await repository.usage_summary(
            conn,
            tenant_id=tenant.tenant_id,
            time_zone=tenant.time_zone,
            granularity=query.granularity,
            start=start,
            end=end,
            event_type=query.event_type,
        )
        as_of = await repository.as_of(conn)
    tz = ZoneInfo(tenant.time_zone)
    return UsageResponse(
        tenant_id=tenant.tenant_id,
        time_zone=tenant.time_zone,
        granularity=query.granularity,
        as_of=as_of,
        buckets=[
            UsageBucket(start=s.astimezone(tz), event_type=e, quantity=q, events=n)
            for s, e, q, n in rows
        ],
    )


async def list_events(
    db: Database, tenant: Tenant, query: EventsQuery, statement_timeout_ms: int
) -> EventsPage:
    after = decode_cursor(query.cursor) if query.cursor else None
    async with tenant_transaction(db.read, tenant.tenant_id, statement_timeout_ms) as conn:
        # One extra row tells us whether another page exists without a count query.
        rows = await repository.events_page(
            conn,
            tenant_id=tenant.tenant_id,
            start=query.from_,
            end=query.to,
            event_type=query.event_type,
            after=after,
            limit=query.limit + 1,
        )
    items = [
        EventItem(event_id=i, event_type=e, quantity=q, occurred_at=at)
        for i, e, q, at in rows[: query.limit]
    ]
    last = items[-1] if len(rows) > query.limit else None
    return EventsPage(
        items=items,
        next_cursor=encode_cursor(last.occurred_at, last.event_id) if last else None,
    )
