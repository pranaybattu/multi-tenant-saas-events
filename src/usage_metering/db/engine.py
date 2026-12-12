"""Async SQLAlchemy engines for the write primary and the read endpoint.

We use SQLAlchemy for pooling and Alembic, and write SQL with Core statements or `text()`;
there is no ORM on the hot paths.
"""

from dataclasses import dataclass

from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from usage_metering.core.config import Settings


@dataclass(frozen=True, slots=True)
class Database:
    write: AsyncEngine
    read: AsyncEngine

    async def dispose(self) -> None:
        await self.write.dispose()
        if self.read is not self.write:
            await self.read.dispose()


def _engine(url: str, settings: Settings) -> AsyncEngine:
    return create_async_engine(
        url,
        pool_size=settings.db_pool_size,
        max_overflow=0,  # a hard cap keeps the total under PgBouncer's limit
        pool_pre_ping=True,
        connect_args={
            # Behind PgBouncer in transaction mode, prepared statements must be disabled.
            "statement_cache_size": 0,
            "server_settings": {"timezone": "UTC"},
        },
    )


def create_database(settings: Settings) -> Database:
    """Engines connect lazily, so this does no I/O and is safe to call at startup."""
    write = _engine(str(settings.write_database_url), settings)
    if settings.read_database_url is None:
        return Database(write=write, read=write)
    return Database(write=write, read=_engine(str(settings.read_database_url), settings))
