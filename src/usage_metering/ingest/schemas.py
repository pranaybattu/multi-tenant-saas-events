"""The `usage-events` message contract, shared with every producer (including the load test).

Key: str(tenant_id) as UTF-8 (whales may use "tenant_id:shard"); the key only steers Kafka
partitioning, so the consumer never reads it. Value: the JSON object below. Anything that
fails validation goes to the DLQ instead of blocking its partition.
"""

from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field


class UsageEvent(BaseModel):
    # strict: "5" is not a quantity and 1.0 is not a tenant id; producers must send real types.
    model_config = ConfigDict(frozen=True, extra="forbid", strict=True)

    event_id: UUID  # strict JSON mode still accepts the canonical string form
    tenant_id: int = Field(ge=1, le=2**31 - 1)  # tenants.tenant_id is a Postgres int
    event_type: str = Field(pattern=r"^[a-z0-9_.]{1,64}$")
    quantity: int = Field(ge=0, le=10**12)
    # Naive timestamps are rejected: guessing their zone would put usage in the wrong bucket.
    occurred_at: AwareDatetime


def parse_event(value: bytes | None) -> UsageEvent:
    """Raise `ValueError` (pydantic's ValidationError is one) for anything off-contract."""
    if value is None:
        raise ValueError("message has no value")
    return UsageEvent.model_validate_json(value)
