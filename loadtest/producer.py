"""Write-path load: produce synthetic usage events to Kafka at a fixed rate.

    uv run python loadtest/producer.py --rate 1200 --duration 15m --duplicate-share 0.01

Same tenant skew as the seeder; duplicates resend an earlier message byte-for-byte (same
event_id and occurred_at) so the consumer's dedup is exercised. --whale-backlog holds tenant
1's events for that long and then releases them in one burst, which is what the consumer sees
when the whale's partition comes back after an outage.
"""

import argparse
import asyncio
import json
import os
import random
import re
import time
import uuid
from collections import deque
from datetime import UTC, datetime, timedelta

from aiokafka import AIOKafkaProducer

EVENT_TYPES = (
    ("api_calls", 1),
    ("api_calls", 1),
    ("api_calls", 1),
    ("api_calls", 1),
    ("compute_seconds", 300),
    ("compute_seconds", 300),
    ("storage_gb_hours", 100),
    ("egress_mb", 1000),
    ("ai_tokens", 4000),
    ("ai_tokens", 4000),
)
LATE_WINDOW = timedelta(days=2)


def duration(text: str) -> float:
    """'90', '90s', '2m', '1h' -> seconds."""
    m = re.fullmatch(r"(\d+(?:\.\d+)?)([smh]?)", text.strip())
    if not m:
        raise argparse.ArgumentTypeError(f"bad duration {text!r}; use e.g. 90s, 2m, 1h")
    return float(m[1]) * {"": 1, "s": 1, "m": 60, "h": 3600}[m[2]]


def share(text: str) -> float:
    v = float(text)
    if not 0 <= v <= 1:
        raise argparse.ArgumentTypeError("shares are fractions in [0, 1]")
    return v


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument(
        "--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    )
    p.add_argument("--topic", default=os.environ.get("KAFKA_TOPIC", "usage-events"))
    p.add_argument("--rate", type=float, default=116, help="events/s (default 116)")
    p.add_argument("--duration", type=duration, default=duration("1m"))
    p.add_argument("--tenants", type=int, default=1000)
    p.add_argument("--whale-share", type=share, default=0.1, help="tenant 1's share of events")
    p.add_argument("--duplicate-share", type=share, default=0.0, help="share of resent events")
    p.add_argument("--late-share", type=share, default=0.0, help="share up to 2 days old")
    p.add_argument("--whale-backlog", type=duration, default=0.0, help="hold tenant 1 this long")
    return p.parse_args()


def make_event(a: argparse.Namespace, now: datetime) -> tuple[int, bytes, bytes]:
    if random.random() < a.whale_share:  # noqa: S311 - load generator, not crypto
        tenant = 1
    else:  # the seeder's random()^3 skew over the remaining tenants
        tenant = 2 + int((a.tenants - 1) * random.random() ** 3)  # noqa: S311
    event_type, max_qty = random.choice(EVENT_TYPES)  # noqa: S311
    occurred = now - LATE_WINDOW * random.random() if random.random() < a.late_share else now  # noqa: S311
    value = {
        "event_id": str(uuid.uuid4()),
        "tenant_id": tenant,
        "event_type": event_type,
        "quantity": random.randint(1, max_qty),  # noqa: S311
        "occurred_at": occurred.isoformat(),
    }
    return tenant, str(tenant).encode(), json.dumps(value).encode()


async def main() -> None:
    a = parse_args()
    producer = AIOKafkaProducer(bootstrap_servers=a.bootstrap, acks="all", linger_ms=5)
    await producer.start()
    recent: deque[tuple[bytes, bytes]] = deque(maxlen=10_000)
    held: list[tuple[bytes, bytes]] = []
    counts = {"sent": 0, "duplicates": 0, "held": 0, "errors": 0}
    pending: set[asyncio.Future[object]] = set()

    def delivered(fut: asyncio.Future[object]) -> None:
        pending.discard(fut)
        if fut.exception() is not None:
            counts["errors"] += 1

    async def send(key: bytes, value: bytes) -> None:
        fut = await producer.send(a.topic, value=value, key=key)
        pending.add(fut)
        fut.add_done_callback(delivered)

    async def release(elapsed: float) -> None:
        print(f"t={elapsed:.0f}s releasing {len(held):,} held whale events", flush=True)
        for key, value in held:
            await send(key, value)
        counts["sent"] += len(held)
        held.clear()

    print(
        f"producing {a.rate:g} ev/s for {a.duration:g}s to {a.topic}@{a.bootstrap} "
        f"(whale {a.whale_share:.0%}, dup {a.duplicate_share:.1%}, late {a.late_share:.1%}, "
        f"whale backlog {a.whale_backlog:g}s)",
        flush=True,
    )
    start = last_report = time.monotonic()
    produced = last_produced = 0
    try:
        while (elapsed := time.monotonic() - start) < a.duration:
            if held and elapsed >= a.whale_backlog:
                await release(elapsed)
            now = datetime.now(UTC)
            while produced < int(a.rate * elapsed):
                produced += 1
                if recent and random.random() < a.duplicate_share:  # noqa: S311
                    key, value = random.choice(recent)  # noqa: S311
                    counts["duplicates"] += 1
                else:
                    tenant, key, value = make_event(a, now)
                    recent.append((key, value))
                    if tenant == 1 and elapsed < a.whale_backlog:
                        held.append((key, value))
                        counts["held"] += 1
                        continue
                await send(key, value)
                counts["sent"] += 1
            if time.monotonic() - last_report >= 5:
                rate = (produced - last_produced) / (time.monotonic() - last_report)
                print(f"t={elapsed:.0f}s rate={rate:.0f} ev/s {counts}", flush=True)
                last_report, last_produced = time.monotonic(), produced
            await asyncio.sleep(0.01)
        if held:  # backlog longer than the run: release at the end
            await release(time.monotonic() - start)
        await producer.flush()
        if pending:
            await asyncio.wait(pending)
    finally:
        await producer.stop()
    took = time.monotonic() - start
    print(f"done in {took:.1f}s: {produced:,} generated ({produced / took:.0f} ev/s), {counts}")
    if counts["errors"]:
        raise SystemExit(1)


if __name__ == "__main__":
    asyncio.run(main())
