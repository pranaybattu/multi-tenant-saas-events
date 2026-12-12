"""The guarantees the schema itself must give, independent of application code."""

import uuid

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine

from usage_metering.db.session import tenant_transaction

pytestmark = pytest.mark.integration

INSERT = text(
    "insert into usage_events (tenant_id, event_id, event_type, quantity, occurred_at)"
    " values (:t, :e, 'api_calls', 1, now()) on conflict do nothing"
)


async def test_partitions_exist_for_today(owner_engine: AsyncEngine) -> None:
    async with owner_engine.connect() as conn:
        n = await conn.scalar(
            text("select count(*) from pg_inherits where inhparent = 'usage_events'::regclass")
        )
    assert n and n >= 3


async def test_primary_key_dedups_redelivery(ingest_engine: AsyncEngine) -> None:
    event_id = uuid.uuid4()
    async with ingest_engine.begin() as conn:
        await conn.execute(text("set local timezone = 'UTC'"))
        first = await conn.execute(INSERT, {"t": 1, "e": event_id})
        # Same event, same transaction-start now(): the PK swallows the replay.
        second = await conn.execute(INSERT, {"t": 1, "e": event_id})
    assert (first.rowcount, second.rowcount) == (1, 0)


async def test_tenant_sees_only_its_rows(
    ingest_engine: AsyncEngine, api_engine: AsyncEngine
) -> None:
    async with ingest_engine.begin() as conn:
        for tenant in (101, 102):
            await conn.execute(INSERT, {"t": tenant, "e": uuid.uuid4()})

    async with tenant_transaction(api_engine, 101, statement_timeout_ms=1000) as conn:
        tenants = await conn.scalars(
            text("select distinct tenant_id from usage_events where tenant_id in (101, 102)")
        )
        assert set(tenants) == {101}


async def test_missing_tenant_scope_fails_closed(
    ingest_engine: AsyncEngine, api_engine: AsyncEngine
) -> None:
    async with ingest_engine.begin() as conn:
        await conn.execute(INSERT, {"t": 103, "e": uuid.uuid4()})
    async with api_engine.connect() as conn:
        assert await conn.scalar(text("select count(*) from usage_events")) == 0


async def test_api_role_cannot_write(api_engine: AsyncEngine) -> None:
    with pytest.raises(DBAPIError, match="permission denied"):
        async with tenant_transaction(api_engine, 1, statement_timeout_ms=1000) as conn:
            await conn.execute(INSERT, {"t": 1, "e": uuid.uuid4()})
