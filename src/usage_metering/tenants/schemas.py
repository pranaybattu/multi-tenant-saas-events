"""The tenant as the rest of the app sees it: an id to scope queries and a zone to read in."""

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Tenant:
    tenant_id: int
    time_zone: str  # IANA name, e.g. "Asia/Kolkata"
