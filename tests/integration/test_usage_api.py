"""The read API end to end: real app, real Postgres, connected as the `api` role."""

from datetime import datetime, timedelta

import pytest
from httpx import AsyncClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from usage_metering.core.config import get_settings

from .conftest import Seed

pytestmark = pytest.mark.integration


async def test_day_totals_follow_the_tenants_midnight(api_client: AsyncClient, seed: Seed) -> None:
    d, d1 = seed.day, seed.day + timedelta(days=1)
    response = await api_client.get(
        "/v1/usage", params={"from": str(d), "to": str(d1)}, headers={"X-API-Key": seed.key_a}
    )
    assert response.status_code == 200
    body = response.json()
    assert body["tenant_id"] == 201
    assert body["time_zone"] == "Asia/Kolkata"
    assert body["granularity"] == "day"
    assert datetime.fromisoformat(body["as_of"]) == seed.watermark
    # In UTC all of these rows fall on day D; in IST they split at 18:30Z. Both shards are
    # summed, and the row at D-1 23:45 IST is outside the window.
    assert body["buckets"] == [
        {"start": f"{d}T00:00:00+05:30", "event_type": "api_calls", "quantity": 7, "events": 2},
        {"start": f"{d1}T00:00:00+05:30", "event_type": "api_calls", "quantity": 11, "events": 4},
        {"start": f"{d1}T00:00:00+05:30", "event_type": "storage", "quantity": 50, "events": 1},
    ]


async def test_hourly_and_event_type_filter(api_client: AsyncClient, seed: Seed) -> None:
    d1 = seed.day + timedelta(days=1)
    response = await api_client.get(
        "/v1/usage",
        params={"from": str(d1), "to": str(d1), "granularity": "hour", "event_type": "api_calls"},
        headers={"X-API-Key": seed.key_a},
    )
    assert response.status_code == 200
    assert [(b["start"], b["quantity"]) for b in response.json()["buckets"]] == [
        (f"{d1}T00:00:00+05:30", 10),
        (f"{d1}T05:00:00+05:30", 1),
    ]


async def test_keyset_pagination_returns_every_row_once(
    api_client: AsyncClient, seed: Seed
) -> None:
    params: dict[str, str | int] = {
        "from": f"{seed.day}T00:00:00Z",
        "to": f"{seed.day + timedelta(days=1)}T00:00:00Z",
        "limit": 7,
    }
    seen: list[str] = []
    pages = 0
    while True:
        response = await api_client.get(
            "/v1/events", params=params, headers={"X-API-Key": seed.key_a}
        )
        assert response.status_code == 200
        body = response.json()
        seen += [item["event_id"] for item in body["items"]]
        pages += 1
        if body["next_cursor"] is None:
            break
        params["cursor"] = body["next_cursor"]
    # 25 rows, pairs sharing a timestamp, so event_id breaks ties across page boundaries.
    assert seen == [str(e) for e in seed.events_a]
    assert pages == 4


async def test_invalid_cursor_is_422(api_client: AsyncClient, seed: Seed) -> None:
    response = await api_client.get(
        "/v1/events",
        params={"from": "2024-01-01T00:00:00Z", "to": "2024-01-02T00:00:00Z", "cursor": "x"},
        headers={"X-API-Key": seed.key_a},
    )
    assert response.status_code == 422


async def test_statement_timeout_is_503(
    api_client: AsyncClient, seed: Seed, owner_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DB_STATEMENT_TIMEOUT_MS", "100")
    get_settings.cache_clear()
    # Lock waits count toward statement_timeout, so a held lock makes the read time out.
    async with owner_engine.begin() as conn:
        await conn.execute(text("lock table usage_rollup in access exclusive mode"))
        response = await api_client.get(
            "/v1/usage",
            params={"from": str(seed.day), "to": str(seed.day)},
            headers={"X-API-Key": seed.key_a},
        )
    assert response.status_code == 503
    assert "statement timeout" in response.json()["detail"]
