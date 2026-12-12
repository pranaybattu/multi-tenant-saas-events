"""A real Postgres per test session (testcontainers), migrated to head, with one login user
per service role so tests exercise the same grants and RLS policies as production."""

import os
import subprocess
import sys
from collections.abc import AsyncIterator, Iterator

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from testcontainers.community.postgres import PostgresContainer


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
