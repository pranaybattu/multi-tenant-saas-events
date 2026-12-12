"""A real Postgres per test session (testcontainers), migrated to head, with one login user
per service role so tests exercise the same grants and RLS policies as production."""

import os
import subprocess
import sys
import uuid
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from testcontainers.community.postgres import PostgresContainer

from usage_metering.core.config import get_settings
from usage_metering.tenants.service import hash_api_key


@pytest.fixture(scope="session")
def postgres() -> Iterator[PostgresContainer]:
    with PostgresContainer("postgres:17-alpine", driver="asyncpg") as pg:
        url = pg.get_connection_url()
        subprocess.run(
            [sys.executable, "-m", "alembic", "upgrade", "head"],
            env={**os.environ, "MIGRATION_DATABASE_URL": url},
            check=True,
        )
        yield pg


def _url_for(pg: PostgresContainer, user: str) -> str:
    host, port = pg.get_container_host_ip(), pg.get_exposed_port(5432)
    return f"postgresql+asyncpg://{user}:{user}@{host}:{port}/{pg.dbname}"


@pytest.fixture(scope="session")
async def owner_engine(postgres: PostgresContainer) -> AsyncIterator[AsyncEngine]:
    engine = create_async_engine(postgres.get_connection_url())
    async with engine.begin() as conn:
        for user, role in (("api", "usage_api"), ("ingest", "usage_ingest")):
            await conn.execute(text(f"create user {user} password '{user}' in role {role}"))
    yield engine
    await engine.dispose()


@pytest.fixture(scope="session")
async def api_engine(
    postgres: PostgresContainer, owner_engine: AsyncEngine
) -> AsyncIterator[AsyncEngine]:
    engine = create_async_engine(_url_for(postgres, "api"))
    yield engine
    await engine.dispose()


@pytest.fixture(scope="session")
async def ingest_engine(
    postgres: PostgresContainer, owner_engine: AsyncEngine
) -> AsyncIterator[AsyncEngine]:
    engine = create_async_engine(_url_for(postgres, "ingest"))
    yield engine
    await engine.dispose()


@pytest.fixture
async def api_client(
    postgres: PostgresContainer, owner_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[AsyncClient]:
    """The real app, connected as the `api` login user, so requests go through its RLS."""
    from usage_metering.main import create_app

    monkeypatch.setenv("WRITE_DATABASE_URL", _url_for(postgres, "api"))
    get_settings.cache_clear()
    app = create_app()
    async with app.router.lifespan_context(app):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            yield c


@dataclass(frozen=True)
class Seed:
    """Two tenants with rollup rows around an IST midnight and raw events for paging."""

    day: date  # D: a recent UTC date with partitions
    key_a: str  # tenant 201, Asia/Kolkata
    key_b: str  # tenant 202, UTC
    events_a: list[uuid.UUID]  # in (occurred_at, event_id) order
    events_b: list[uuid.UUID]
    watermark: datetime


@pytest.fixture(scope="session")
async def seed(owner_engine: AsyncEngine) -> Seed:
    day = datetime.now(UTC).date() - timedelta(days=3)
    d = datetime.combine(day, time(), tzinfo=UTC)
    watermark = d + timedelta(hours=12)
    events: dict[int, list[tuple[datetime, uuid.UUID]]] = {
        201: sorted((d + timedelta(minutes=i // 2), uuid.uuid4()) for i in range(25)),
        202: sorted((d + timedelta(minutes=i), uuid.uuid4()) for i in range(10)),
    }
    # (tenant, bucket, event_type, shard, quantity, events)
    rollup = [
        (201, d - timedelta(hours=5, minutes=45), "api_calls", 0, 100, 1),  # D-1 23:45 IST
        (201, d + timedelta(hours=18, minutes=15), "api_calls", 0, 5, 1),  # D 23:45 IST
        (201, d + timedelta(hours=18, minutes=15), "api_calls", 1, 2, 1),  # second shard
        (201, d + timedelta(hours=18, minutes=30), "api_calls", 0, 10, 3),  # D+1 00:00 IST
        (201, d + timedelta(hours=23, minutes=45), "api_calls", 0, 1, 1),  # D+1 05:15 IST
        (201, d + timedelta(hours=18, minutes=30), "storage", 0, 50, 1),
        (202, d + timedelta(hours=18, minutes=15), "api_calls", 0, 1000, 1),
        (202, d + timedelta(hours=18, minutes=30), "api_calls", 0, 1000, 1),
    ]
    async with owner_engine.begin() as conn:
        await conn.execute(text("select ensure_partitions(:t)"), {"t": d - timedelta(days=2)})
        await conn.execute(
            text(
                "insert into tenants (tenant_id, name, time_zone, api_key_hash)"
                " values (:t, :n, :tz, :h)"
            ),
            [
                {"t": 201, "n": "a", "tz": "Asia/Kolkata", "h": hash_api_key("key-a")},
                {"t": 202, "n": "b", "tz": "UTC", "h": hash_api_key("key-b")},
            ],
        )
        await conn.execute(
            text(
                "insert into usage_events (tenant_id, event_id, event_type, quantity, occurred_at)"
                " values (:t, :e, 'api_calls', 1, :at)"
            ),
            [{"t": t, "e": e, "at": at} for t, rows in events.items() for at, e in rows],
        )
        await conn.execute(
            text(
                "insert into usage_rollup (tenant_id, bucket, event_type, shard, quantity, events)"
                " values (:t, :b, :et, :s, :q, :n)"
            ),
            [dict(zip(("t", "b", "et", "s", "q", "n"), r, strict=True)) for r in rollup],
        )
        await conn.execute(
            text("insert into ingest_watermarks (topic, partition, watermark) values ('t', 0, :w)"),
            {"w": watermark},
        )
    return Seed(
        day=day,
        key_a="key-a",
        key_b="key-b",
        events_a=[e for _, e in events[201]],
        events_b=[e for _, e in events[202]],
        watermark=watermark,
    )
