from httpx import AsyncClient


async def test_missing_key_is_rejected_before_touching_the_database(client: AsyncClient) -> None:
    # The unit-test database URL points nowhere, so a 401 proves no query was attempted.
    response = await client.get("/v1/usage", params={"from": "2024-01-01", "to": "2024-01-01"})
    assert response.status_code == 401
