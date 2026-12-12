"""FastAPI dependencies shared across domains."""

from typing import Annotated

from fastapi import Depends, Request

from usage_metering.core.config import Settings, get_settings
from usage_metering.db.engine import Database


def get_database(request: Request) -> Database:
    db: Database = request.app.state.db
    return db


DatabaseDep = Annotated[Database, Depends(get_database)]
SettingsDep = Annotated[Settings, Depends(get_settings)]
