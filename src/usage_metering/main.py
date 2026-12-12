"""Read API application.

Run locally: `uv run fastapi dev src/usage_metering/main.py`
In containers: `uvicorn usage_metering.main:app --workers <vCPUs>` (see compose.yaml).
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.responses import ORJSONResponse
from sqlalchemy import text

from usage_metering.core.config import get_settings
from usage_metering.core.logging import configure_logging
from usage_metering.db.engine import create_database
from usage_metering.dependencies import DatabaseDep
from usage_metering.usage.router import router as usage_router


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    configure_logging(settings.log_level)
    app.state.db = create_database(settings)
    yield
    await app.state.db.dispose()


def create_app() -> FastAPI:
    app = FastAPI(
        title="Usage events",
        version="0.1.0",
        lifespan=lifespan,
        default_response_class=ORJSONResponse,
    )
    app.include_router(usage_router)

    @app.get("/healthz", tags=["ops"])
    async def healthz() -> dict[str, str]:
        """Liveness: the process is up. Never touches the database."""
        return {"status": "ok"}

    @app.get("/readyz", tags=["ops"])
    async def readyz(db: DatabaseDep) -> dict[str, str]:
        """Readiness: the read endpoint answers. A load balancer stops routing here if not."""
        async with db.read.connect() as conn:
            await conn.execute(text("select 1"))
        return {"status": "ok"}

    return app


app = create_app()
