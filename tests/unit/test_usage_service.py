from datetime import UTC, date, datetime, timedelta
from uuid import uuid4

import pytest
from fastapi import HTTPException
from pydantic import ValidationError

from usage_metering.usage.schemas import EventsQuery, UsageQuery
from usage_metering.usage.service import decode_cursor, encode_cursor, local_window


def test_usage_query_accepts_366_days() -> None:
    q = UsageQuery.model_validate({"from": "2024-01-01", "to": "2024-12-31"})
    assert q.from_ == date(2024, 1, 1)


@pytest.mark.parametrize(
    ("first", "last"),
    [("2024-01-02", "2024-01-01"), ("2024-01-01", "2025-01-01")],
    ids=["reversed", "367-days"],
)
def test_usage_query_rejects_bad_ranges(first: str, last: str) -> None:
    with pytest.raises(ValidationError):
        UsageQuery.model_validate({"from": first, "to": last})


@pytest.mark.parametrize(
    "params",
    [
        {"from": "2024-01-01T00:00:00Z", "to": "2024-02-01T00:00:01Z"},  # > 31 days
        {"from": "2024-01-01T00:00:00", "to": "2024-01-02T00:00:00"},  # naive
        {"from": "2024-01-01T00:00:00Z", "to": "2024-01-02T00:00:00Z", "limit": 1001},
    ],
)
def test_events_query_rejects(params: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        EventsQuery.model_validate(params)


def test_cursor_round_trip() -> None:
    at, event_id = datetime(2024, 3, 1, 12, 0, 0, 123456, tzinfo=UTC), uuid4()
    cursor = encode_cursor(at, event_id)
    assert "=" not in cursor
    assert decode_cursor(cursor) == (at, event_id)


@pytest.mark.parametrize("cursor", ["not base64!", "aGVsbG8", encode_cursor.__name__])
def test_garbage_cursor_is_a_client_error(cursor: str) -> None:
    with pytest.raises(HTTPException) as info:
        decode_cursor(cursor)
    assert info.value.status_code == 422


@pytest.mark.parametrize(
    ("time_zone", "offset"),
    [
        ("Asia/Kolkata", timedelta(hours=5, minutes=30)),
        ("Asia/Kathmandu", timedelta(hours=5, minutes=45)),
    ],
)
def test_local_window_converts_to_utc(time_zone: str, offset: timedelta) -> None:
    start, end = local_window(date(2024, 3, 1), date(2024, 3, 2), time_zone)
    assert start == datetime(2024, 3, 1, tzinfo=UTC) - offset
    assert end == datetime(2024, 3, 3, tzinfo=UTC) - offset
    assert start.tzinfo is UTC
