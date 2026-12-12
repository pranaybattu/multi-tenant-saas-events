"""SQL for the tenants table. It has no row-level security: looking a tenant up by key is
how we learn which tenant to scope to, so it runs on a bare connection."""

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from usage_metering.tenants.schemas import Tenant

_BY_KEY_HASH = text("select tenant_id, time_zone from tenants where api_key_hash = :key_hash")


async def get_by_key_hash(engine: AsyncEngine, key_hash: bytes) -> Tenant | None:
    async with engine.connect() as conn:
        row = (await conn.execute(_BY_KEY_HASH, {"key_hash": key_hash})).one_or_none()
    return None if row is None else Tenant(tenant_id=row.tenant_id, time_zone=row.time_zone)
