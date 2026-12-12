"""Alembic environment. Migrations are hand-written SQL (no ORM models to autogenerate from).

Migrations run as the schema owner, never as the API or ingest roles:
    export MIGRATION_DATABASE_URL=postgresql+asyncpg://postgres:postgres@localhost:5432/usage
    uv run alembic upgrade head
"""

import asyncio
import os

from alembic import context
from sqlalchemy.ext.asyncio import create_async_engine


async def run_migrations_online() -> None:
    engine = create_async_engine(os.environ["MIGRATION_DATABASE_URL"])
    async with engine.connect() as conn:
        await conn.run_sync(
            lambda sync_conn: context.configure(connection=sync_conn, target_metadata=None)
        )
        async with conn.begin():
            await conn.run_sync(lambda _: context.run_migrations())
    await engine.dispose()


asyncio.run(run_migrations_online())
