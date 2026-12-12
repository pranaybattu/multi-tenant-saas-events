"""Multi-tenant end to end: one tenant's key must never surface another tenant's rows, on any
endpoint. RLS is the backstop; these tests check the whole path, key to response."""

from datetime import timedelta

import pytest
from httpx import AsyncClient

from .conftest import Seed

pytestmark = pytest.mark.integration


@pytest.mark.parametrize(("key", "tenant"), [("key-a", 201), ("key-b", 202)])
async def test_usage_is_scoped_to_the_keys_tenant(
    api_client: AsyncClient, seed: Seed, key: str, tenant: int
) -> None:
    response = await api_client.get(
        "/v1/usage",
        params={"from": str(seed.day), "to": str(seed.day + timedelta(days=1))},
        headers={"X-API-Key": key},
    )
    assert response.status_code == 200
    body = response.json()
    assert body["tenant_id"] == tenant
    has_b_rows = any(b["quantity"] >= 1000 for b in body["buckets"])
    assert has_b_rows == (tenant == 202)


@pytest.mark.parametrize("tenant", [201, 202])
async def test_events_are_scoped_to_the_keys_tenant(
    api_client: AsyncClient, seed: Seed, tenant: int
) -> None:
    key, expected = (seed.key_a, seed.events_a) if tenant == 201 else (seed.key_b, seed.events_b)
    response = await api_client.get(
        "/v1/events",
        params={
            "from": f"{seed.day}T00:00:00Z",
            "to": f"{seed.day + timedelta(days=1)}T00:00:00Z",
            "limit": 1000,
        },
        headers={"X-API-Key": key},
    )
    assert response.status_code == 200
    assert [i["event_id"] for i in response.json()["items"]] == [str(e) for e in expected]


@pytest.mark.parametrize("path", ["/v1/usage", "/v1/events"])
@pytest.mark.parametrize("headers", [{}, {"X-API-Key": "not-a-key"}], ids=["missing", "unknown"])
async def test_bad_key_is_401(
    api_client: AsyncClient, seed: Seed, path: str, headers: dict[str, str]
) -> None:
    params = {"from": f"{seed.day}", "to": f"{seed.day}"}
    response = await api_client.get(path, params=params, headers=headers)
    assert response.status_code == 401
