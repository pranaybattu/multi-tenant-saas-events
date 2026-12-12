from datetime import UTC, datetime, timedelta, timezone

from usage_metering.ingest.writer import aggregate_rollup, bucket_floor

IST = timezone(timedelta(hours=5, minutes=30))
NPT = timezone(timedelta(hours=5, minutes=45))


def test_bucket_floor_is_15_minutes_in_utc() -> None:
    # 10:07 IST is 04:37 UTC -> 04:30 UTC
    assert bucket_floor(datetime(2026, 12, 1, 10, 7, 59, 999, tzinfo=IST)) == datetime(
        2026, 12, 1, 4, 30, tzinfo=UTC
    )
    # 00:05 Nepal is 18:20 UTC the previous day -> 18:15 UTC
    assert bucket_floor(datetime(2026, 12, 1, 0, 5, tzinfo=NPT)) == datetime(
        2026, 11, 30, 18, 15, tzinfo=UTC
    )
    edge = datetime(2026, 12, 1, 4, 45, tzinfo=UTC)
    assert bucket_floor(edge) == edge


def test_aggregate_rollup_sums_per_key_and_sorts_by_primary_key() -> None:
    t0 = datetime(2026, 12, 1, 4, 31, tzinfo=UTC)
    t1 = datetime(2026, 12, 1, 4, 16, tzinfo=UTC)
    rows = aggregate_rollup(
        [
            (2, "api_calls", 5, t0, 0),
            (1, "storage", 1, t0, 1),
            (1, "api_calls", 2, t0, 1),
            (1, "api_calls", 3, t0 + timedelta(minutes=5), 1),  # same bucket
            (1, "api_calls", 4, t1, 1),
            (1, "api_calls", 6, t0, 0),  # other shard: separate row
        ]
    )
    keys = [(r.tenant_id, r.bucket, r.event_type, r.shard) for r in rows]
    assert keys == sorted(keys)
    by_key = {k: (r.quantity, r.events) for k, r in zip(keys, rows, strict=True)}
    assert by_key[(1, bucket_floor(t0), "api_calls", 1)] == (5, 2)
    assert by_key[(1, bucket_floor(t0), "api_calls", 0)] == (6, 1)
    assert len(rows) == 5
