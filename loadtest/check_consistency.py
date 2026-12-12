"""Raw vs rollup consistency: every (tenant, UTC day) must have identical event counts and
quantity sums in usage_events and usage_rollup. Exits 1 on any drift.

    uv run python loadtest/check_consistency.py                     # drift check only
    uv run python loadtest/check_consistency.py --snapshot before.json
    uv run python loadtest/check_consistency.py --compare before.json   # also: totals unchanged

Reads every row, so expect tens of seconds at 50M events. Needs a superuser or BYPASSRLS
URL (default $MIGRATION_DATABASE_URL): row-level security hides rows from everyone else.
"""

import argparse
import asyncio
import json
import os
import sys

import asyncpg

TOTALS = """
select (select count(*) from usage_events) as raw_events,
       (select coalesce(sum(events), 0)::bigint from usage_rollup) as rollup_events
"""

DRIFT = """
with raw as (
    select tenant_id, (occurred_at at time zone 'UTC')::date as day,
           count(*) as events, sum(quantity) as quantity
    from usage_events group by 1, 2
), rollup as (
    select tenant_id, (bucket at time zone 'UTC')::date as day,
           sum(events) as events, sum(quantity) as quantity
    from usage_rollup group by 1, 2
)
select tenant_id, day, r.events as raw_events, u.events as rollup_events,
       r.quantity as raw_quantity, u.quantity as rollup_quantity
from raw r full join rollup u using (tenant_id, day)
where r.events is distinct from u.events or r.quantity is distinct from u.quantity
order by tenant_id, day
limit 50
"""


async def fetch(url: str) -> tuple[dict[str, int], list[asyncpg.Record]]:
    conn = await asyncpg.connect(url.replace("+asyncpg", ""))
    try:
        # One snapshot for both queries, so live ingest cannot make them disagree.
        async with conn.transaction(isolation="repeatable_read", readonly=True):
            return dict(await conn.fetchrow(TOTALS)), await conn.fetch(DRIFT)
    finally:
        await conn.close()


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--database-url", default=os.environ.get("MIGRATION_DATABASE_URL"))
    g = p.add_mutually_exclusive_group()
    g.add_argument("--snapshot", help="write totals to this JSON file")
    g.add_argument("--compare", help="fail if totals differ from this snapshot")
    a = p.parse_args()
    if not a.database_url:
        p.error("--database-url or MIGRATION_DATABASE_URL is required")

    totals, drift = asyncio.run(fetch(a.database_url))

    print(f"totals: {totals}")
    ok = True
    if drift:
        ok = False
        print(f"DRIFT in {len(drift)} tenant-days (first 50):")
        for row in drift:
            print("  ", dict(row))
    if totals["raw_events"] != totals["rollup_events"]:
        ok = False
        print("DRIFT: raw count != rollup sum(events)")
    if a.snapshot:
        with open(a.snapshot, "w") as f:
            json.dump(totals, f)
        print(f"snapshot written to {a.snapshot}")
    if a.compare:
        with open(a.compare) as f:
            before = json.load(f)
        if before != totals:
            ok = False
            print(f"CHANGED since snapshot: before={before} now={totals}")
        else:
            print("totals unchanged since snapshot")
    print("OK" if ok else "FAILED")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
