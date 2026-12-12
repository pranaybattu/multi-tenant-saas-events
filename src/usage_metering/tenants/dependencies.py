"""`TenantDep`: the authenticated tenant for this request, or a 401."""

from typing import Annotated

from fastapi import Depends, Header, HTTPException, status

from usage_metering.dependencies import DatabaseDep
from usage_metering.tenants.schemas import Tenant
from usage_metering.tenants.service import authenticate


async def current_tenant(
    db: DatabaseDep, x_api_key: Annotated[str | None, Header()] = None
) -> Tenant:
    tenant = await authenticate(db, x_api_key) if x_api_key else None
    if tenant is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED, detail="missing or invalid X-API-Key"
        )
    return tenant


TenantDep = Annotated[Tenant, Depends(current_tenant)]
