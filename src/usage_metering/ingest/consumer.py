"""The Kafka loop: poll a batch, dead-letter what cannot be written, write the rest, commit.

Offsets are committed only after the database transaction commits. A crash between the two
redelivers the batch and the writer's primary key absorbs it, so the effect is exactly-once.
Nothing is ever dropped silently: a message is either written or in the DLQ with a reason.
"""

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer  # type: ignore[import-untyped]
from aiokafka.errors import CommitFailedError  # type: ignore[import-untyped]
from aiokafka.structs import ConsumerRecord, TopicPartition  # type: ignore[import-untyped]
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine

from usage_metering.core.config import Settings
from usage_metering.ingest.schemas import UsageEvent, parse_event
from usage_metering.ingest.writer import ensure_partitions, write_batch

log = logging.getLogger(__name__)

# Older than the partitions we keep: creating partitions for it would resurrect dropped days.
MAX_EVENT_AGE = timedelta(days=60)
# ensure_partitions() builds only a few days ahead; anything later is a producer clock bug.
MAX_CLOCK_SKEW = timedelta(days=1)
ENSURE_PARTITIONS_EVERY_S = 600.0
MAX_BACKOFF_S = 30.0
# Connection exceptions, serialization failure, deadlock, admin shutdown, out of resources.
_TRANSIENT_SQLSTATES = ("08", "40001", "40P01", "57P0", "53")


def triage(value: bytes | None, now: datetime) -> UsageEvent | str:
    """Return the event to write, or the reason it belongs in the DLQ."""
    try:
        event = parse_event(value)
    except ValueError as exc:  # pydantic's ValidationError included
        return f"invalid message: {exc}"
    if event.occurred_at < now - MAX_EVENT_AGE:
        return f"occurred_at older than {MAX_EVENT_AGE.days} days"
    if event.occurred_at > now + MAX_CLOCK_SKEW:
        return f"occurred_at more than {MAX_CLOCK_SKEW.days} day(s) in the future"
    return event


def is_transient(exc: BaseException) -> bool:
    if isinstance(exc, OSError):  # includes TimeoutError and ConnectionError
        return True
    if isinstance(exc, DBAPIError):
        sqlstate = getattr(exc.orig, "sqlstate", None) or ""
        return exc.connection_invalidated or sqlstate.startswith(_TRANSIENT_SQLSTATES)
    return False


async def _retrying[T](op: Callable[[], Awaitable[T]], stop: asyncio.Event) -> T:
    """Retry transient DB errors with capped exponential backoff, forever.

    On shutdown we give up instead: offsets stay uncommitted, so the batch is redelivered.
    Anything else is a bug or a schema mismatch; it propagates and the process exits.
    """
    delay = 0.1
    while True:
        try:
            return await op()
        except Exception as exc:
            if stop.is_set() or not is_transient(exc):
                raise
            log.warning("transient database error, retrying in %.1fs: %s", delay, exc)
            await asyncio.sleep(delay)
            delay = min(delay * 2, MAX_BACKOFF_S)


async def run(settings: Settings, engine: AsyncEngine, stop: asyncio.Event) -> None:
    """Consume until `stop` is set; the in-flight batch is finished and committed first."""
    consumer = AIOKafkaConsumer(
        settings.kafka_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=settings.kafka_group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    # acks=all: a DLQ write must be durable before we commit the offset that skips it.
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers, acks="all", enable_idempotence=True
    )
    async with producer, consumer:
        next_ensure = 0.0
        while not stop.is_set():
            if time.monotonic() >= next_ensure:
                await _retrying(lambda: ensure_partitions(engine), stop)
                next_ensure = time.monotonic() + ENSURE_PARTITIONS_EVERY_S

            batch = await consumer.getmany(
                timeout_ms=settings.ingest_poll_timeout_ms,
                max_records=settings.ingest_batch_size,
            )
            if not batch:
                continue
            await _process(batch, settings, engine, producer, stop)
            try:
                await consumer.commit({tp: recs[-1].offset + 1 for tp, recs in batch.items()})
            except CommitFailedError:
                # Lost the partitions in a rebalance. The DB commit stands; the new owner
                # replays from the last committed offset and the primary key absorbs it.
                log.warning("offset commit failed after rebalance; batch will be replayed")


async def _process(
    batch: dict[TopicPartition, list[ConsumerRecord]],
    settings: Settings,
    engine: AsyncEngine,
    producer: AIOKafkaProducer,
    stop: asyncio.Event,
) -> None:
    now = datetime.now(UTC)
    events: dict[int, list[UsageEvent]] = {}
    dead_letters = []
    for tp, records in batch.items():
        partition_events = events.setdefault(tp.partition, [])
        for record in records:
            result = triage(record.value, now)
            if isinstance(result, UsageEvent):
                partition_events.append(result)
                continue
            log.warning("dead-lettering %s@%s: %s", tp, record.offset, result)
            dead_letters.append(
                await producer.send(
                    settings.kafka_dlq_topic,
                    value=record.value,
                    key=record.key,
                    headers=[
                        ("error", result[:1000].encode()),
                        ("source_partition", str(tp.partition).encode()),
                        ("source_offset", str(record.offset).encode()),
                    ],
                )
            )
    await asyncio.gather(*dead_letters)  # acked before the offsets covering them are committed

    if any(events.values()):
        inserted = await _retrying(
            lambda: write_batch(engine, settings.kafka_topic, events, settings.rollup_shards),
            stop,
        )
        log.debug("batch written: %d new events, %d dead-lettered", inserted, len(dead_letters))
