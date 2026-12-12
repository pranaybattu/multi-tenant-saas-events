"""Shared fixtures. Integration fixtures (testcontainers Postgres) are added with the schema."""

from collections.abc import AsyncIterator

import pytest
from httpx import ASGITransport, AsyncClient

from usage_metering.core.config import get_settings


@pytest.fixture(autouse=True)
def _test_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("APP_ENV", "test")
    monkeypatch.setenv(
        "WRITE_DATABASE_URL", "postgresql+asyncpg://postgres:postgres@localhost:1/unused"
    )
    get_settings.cache_clear()


@pytest.fixture
async def client() -> AsyncIterator[AsyncClient]:
    from usage_metering.main import create_app

    app = create_app()
    async with app.router.lifespan_context(app):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            yield c
