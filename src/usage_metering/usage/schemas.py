"""Request and response shapes for the read API. The JSON contract is shared with the load
tests, so field names and types here are part of the public API."""

from datetime import date, datetime, timedelta
from typing import Literal, Self
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, Field, model_validator

MAX_SUMMARY_DAYS = 366
MAX_EVENTS_RANGE = timedelta(days=31)

Granularity = Literal["day", "hour"]


class UsageQuery(BaseModel):
    # `from` is a Python keyword, hence the aliases. Both are dates in the tenant's zone.
    from_: date = Field(alias="from")
    to: date  # inclusive
    event_type: str | None = None
    granularity: Granularity = "day"

    @model_validator(mode="after")
    def _check_range(self) -> Self:
        if self.from_ > self.to:
            raise ValueError("'from' must not be after 'to'")
        if (self.to - self.from_).days + 1 > MAX_SUMMARY_DAYS:
            raise ValueError(f"range must be at most {MAX_SUMMARY_DAYS} days")
        return self


class EventsQuery(BaseModel):
    # Aware datetimes only: a naive one would silently mean "UTC" or "server time".
    from_: AwareDatetime = Field(alias="from")
    to: AwareDatetime  # exclusive
    event_type: str | None = None
    limit: int = Field(default=100, ge=1, le=1000)
    cursor: str | None = None

    @model_validator(mode="after")
    def _check_range(self) -> Self:
        if self.from_ >= self.to:
            raise ValueError("'from' must be before 'to'")
        if self.to - self.from_ > MAX_EVENTS_RANGE:
            raise ValueError(f"range must be at most {MAX_EVENTS_RANGE.days} days")
        return self


class UsageBucket(BaseModel):
    start: datetime  # carries the tenant's UTC offset
    event_type: str
    quantity: int
    events: int


class UsageResponse(BaseModel):
    tenant_id: int
    time_zone: str
    granularity: Granularity
    as_of: datetime | None
    buckets: list[UsageBucket]


class EventItem(BaseModel):
    event_id: UUID
    event_type: str
    quantity: int
    occurred_at: datetime


class EventsPage(BaseModel):
    items: list[EventItem]
    next_cursor: str | None
