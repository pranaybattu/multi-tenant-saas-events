import json
import uuid
from datetime import UTC, datetime, timedelta

import pytest

from usage_metering.ingest.consumer import triage
from usage_metering.ingest.schemas import UsageEvent, parse_event

NOW = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)


def _raw(**overrides: object) -> bytes:
    body: dict[str, object] = {
        "event_id": str(uuid.uuid4()),
        "tenant_id": 42,
        "event_type": "api_calls.v2",
        "quantity": 3,
        "occurred_at": "2026-12-01T17:30:00+05:30",
    }
    return json.dumps(body | overrides).encode()


def test_parses_the_contract() -> None:
    event = parse_event(_raw())
    assert (event.tenant_id, event.quantity) == (42, 3)
    assert event.occurred_at == datetime(2026, 12, 1, 12, 0, tzinfo=UTC)


@pytest.mark.parametrize(
    "raw",
    [
        b"not json",
        None,
        _raw(quantity=-1),
        _raw(quantity=10**12 + 1),
        _raw(quantity="3"),  # strings are not numbers
        _raw(tenant_id=True),
        _raw(event_type="API-Calls"),
        _raw(event_type="x" * 65),
        _raw(occurred_at="2026-12-01T12:00:00"),  # no offset: zone unknown
        _raw(event_id="nope"),
        _raw(extra="field"),
    ],
)
def test_rejects_off_contract_messages(raw: bytes | None) -> None:
    with pytest.raises(ValueError):
        parse_event(raw)


def test_triage_routes_bad_and_out_of_range_events_to_dlq() -> None:
    assert isinstance(triage(_raw(), NOW), UsageEvent)
    assert str(triage(b"{", NOW)).startswith("invalid message")
    old = (NOW - timedelta(days=61)).isoformat()
    assert "older than" in str(triage(_raw(occurred_at=old), NOW))
    future = (NOW + timedelta(days=2)).isoformat()
    assert "future" in str(triage(_raw(occurred_at=future), NOW))
