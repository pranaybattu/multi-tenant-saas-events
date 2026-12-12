"""API key -> tenant, with a small in-process cache.

Every request authenticates, so without a cache each read would cost an extra round trip.
Entries live for 60 s: that bounds how long a revoked or rotated key keeps working. Only
hits are cached, so a flood of bad keys cannot fill the cache with junk.
"""

import hashlib
import time

from usage_metering.db.engine import Database
from usage_metering.tenants import repository
from usage_metering.tenants.schemas import Tenant

CACHE_TTL_SECONDS = 60.0
CACHE_MAX_ENTRIES = 10_000

# Keyed by the key's sha256, so raw keys never sit in memory longer than one request.
_cache: dict[bytes, tuple[float, Tenant]] = {}


def hash_api_key(api_key: str) -> bytes:
    return hashlib.sha256(api_key.encode()).digest()


async def authenticate(db: Database, api_key: str) -> Tenant | None:
    key_hash = hash_api_key(api_key)
    now = time.monotonic()
    cached = _cache.get(key_hash)
    if cached is not None and cached[0] > now:
        return cached[1]

    tenant = await repository.get_by_key_hash(db.read, key_hash)
    if tenant is None:
        _cache.pop(key_hash, None)
        return None
    if len(_cache) >= CACHE_MAX_ENTRIES:
        # Dicts keep insertion order, so this drops the oldest entry (FIFO, not LRU).
        _cache.pop(next(iter(_cache)))
    _cache[key_hash] = (now + CACHE_TTL_SECONDS, tenant)
    return tenant
