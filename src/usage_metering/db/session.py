"""Tenant-scoped transactions.

Row-level security policies read `current_setting('app.tenant_id')`. We set it with
`set_config(..., is_local => true)`, which lasts only until the transaction ends, so a
pooled connection (including PgBouncer transaction pooling) can never leak one tenant's
id into the next request.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

_SCOPE = text(
    "select set_config('app.tenant_id', :tenant_id, true),"
    " set_config('statement_timeout', :timeout, true)"
)


@asynccontextmanager
async def tenant_transaction(
    engine: AsyncEngine, tenant_id: int, statement_timeout_ms: int
) -> AsyncIterator[AsyncConnection]:
    """Yield a connection inside one transaction that can only see `tenant_id`'s rows."""
    async with engine.begin() as conn:
        await conn.execute(
            _SCOPE, {"tenant_id": str(tenant_id), "timeout": str(statement_timeout_ms)}
        )
        yield conn
