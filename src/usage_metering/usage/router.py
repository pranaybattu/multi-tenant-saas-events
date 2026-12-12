"""HTTP routes for tenant usage reads. Routes only: parsing is in `schemas`, rules in
`service`.

Authentication is a router-level dependency, so a new endpoint here cannot forget it.
Handlers still declare `TenantDep` to get the value; FastAPI resolves it once per request.
"""

from typing import Annotated

from fastapi import APIRouter, Depends, Query

from usage_metering.dependencies import DatabaseDep, SettingsDep
from usage_metering.tenants.dependencies import TenantDep, current_tenant
from usage_metering.usage import service
from usage_metering.usage.schemas import EventsPage, EventsQuery, UsageQuery, UsageResponse

router = APIRouter(prefix="/v1", tags=["usage"], dependencies=[Depends(current_tenant)])


@router.get("/usage")
async def get_usage(
    query: Annotated[UsageQuery, Query()],
    tenant: TenantDep,
    db: DatabaseDep,
    settings: SettingsDep,
) -> UsageResponse:
    """Usage totals per local day or hour, in the tenant's time zone."""
    return await service.get_usage(db, tenant, query, settings.db_statement_timeout_ms)


@router.get("/events")
async def list_events(
    query: Annotated[EventsQuery, Query()],
    tenant: TenantDep,
    db: DatabaseDep,
    settings: SettingsDep,
) -> EventsPage:
    """Raw events in (occurred_at, event_id) order, keyset-paginated."""
    return await service.list_events(db, tenant, query, settings.db_statement_timeout_ms)
