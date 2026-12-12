"""The batch writer against real Postgres, as the usage_ingest role: replay safety, rollup
consistency with the raw log, and watermarks that only move forward."""

import uuid
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from usage_metering.ingest.schemas import UsageEvent
from usage_metering.ingest.writer import write_batch

pytestmark = pytest.mark.integration

TOPIC = "usage-events-test"


def _event(tenant_id: int, occurred_at: datetime, quantity: int = 1) -> UsageEvent:
    return UsageEvent(
        event_id=uuid.uuid4(),
        tenant_id=tenant_id,
        event_type="api_calls",
        quantity=quantity,
        occurred_at=occurred_at,
    )


async def _snapshot(owner: AsyncEngine, tenant_id: int) -> tuple[object, ...]:
    """Raw totals and rollup rows for one tenant, read as the superuser (bypasses RLS)."""
    async with owner.connect() as conn:
        raw = (
            await conn.execute(
                text(
                    "select count(*), coalesce(sum(quantity), 0) from usage_events"
                    " where tenant_id = :t"
                ),
                {"t": tenant_id},
            )
        ).one()
        rollup = (
            await conn.execute(
                text(
                    "select bucket, event_type, shard, quantity, events from usage_rollup"
                    " where tenant_id = :t order by 1, 2, 3"
                ),
                {"t": tenant_id},
            )
        ).all()
    return tuple(raw), tuple(tuple(r) for r in rollup)


async def test_rollup_matches_raw_and_replay_is_a_no_op(
    ingest_engine: AsyncEngine, owner_engine: AsyncEngine
) -> None:
    now = datetime.now(UTC)
    batch = {
        0: [_event(201, now, 3), _event(201, now - timedelta(minutes=20), 5)],
        1: [_event(201, now, 7), _event(202, now, 1)],
    }
    assert await write_batch(ingest_engine, TOPIC, batch, rollup_shards=2) == 4

    (count, total), rollup = await _snapshot(owner_engine, 201)
    assert (count, total) == (3, 15)
    assert sum(r[3] for r in rollup) == total
    assert sum(r[4] for r in rollup) == count
    assert {r[2] for r in rollup} == {0, 1}  # partition 1 landed on shard 1

    before = await _snapshot(owner_engine, 201)
    assert await write_batch(ingest_engine, TOPIC, batch, rollup_shards=2) == 0
    assert await _snapshot(owner_engine, 201) == before


async def test_duplicates_within_one_batch_count_once(
    ingest_engine: AsyncEngine, owner_engine: AsyncEngine
) -> None:
    event = _event(203, datetime.now(UTC), 4)
    assert await write_batch(ingest_engine, TOPIC, {0: [event, event], 1: [event]}, 1) == 1
    (count, total), rollup = await _snapshot(owner_engine, 203)
    assert (count, total) == (1, 4)
    assert [(r[3], r[4]) for r in rollup] == [(4, 1)]


async def test_watermark_never_moves_backwards(
    ingest_engine: AsyncEngine, owner_engine: AsyncEngine
) -> None:
    topic, now = "watermark-test", datetime.now(UTC)
    await write_batch(ingest_engine, topic, {5: [_event(204, now)]}, 1)
    await write_batch(ingest_engine, topic, {5: [_event(204, now - timedelta(hours=1))]}, 1)
    async with owner_engine.connect() as conn:
        watermark = await conn.scalar(
            text("select watermark from ingest_watermarks where topic = :t and partition = 5"),
            {"t": topic},
        )
    assert watermark == now


async def test_late_event_creates_its_partition(
    ingest_engine: AsyncEngine, owner_engine: AsyncEngine
) -> None:
    late = datetime.now(UTC) - timedelta(days=20)
    assert await write_batch(ingest_engine, TOPIC, {0: [_event(205, late, 2)]}, 1) == 1
    (count, total), _ = await _snapshot(owner_engine, 205)
    assert (count, total) == (1, 2)
