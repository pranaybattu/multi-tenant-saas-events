"""Read API application.

Run locally: `uv run fastapi dev src/usage_metering/main.py`
In containers: `uvicorn usage_metering.main:app --workers <vCPUs>` (see compose.yaml).
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from usage_metering.core.config import get_settings
from usage_metering.core.logging import configure_logging
from usage_metering.db.engine import create_database
from usage_metering.dependencies import DatabaseDep
from usage_metering.usage.router import router as usage_router

QUERY_CANCELED = "57014"  # SQLSTATE raised when statement_timeout fires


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
    )
    app.include_router(usage_router)

    @app.exception_handler(DBAPIError)
    async def statement_timeout(request: Request, exc: DBAPIError) -> JSONResponse:
        """A timed-out read is load shedding, not a bug: tell the client to retry later."""
        if getattr(exc.orig, "sqlstate", None) != QUERY_CANCELED:
            raise exc  # anything else stays a 500
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={"detail": "query exceeded the statement timeout; narrow the range or retry"},
            headers={"Retry-After": "1"},
        )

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
