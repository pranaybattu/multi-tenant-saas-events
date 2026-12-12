"""Let the ingest role read back what it inserted and create its own partitions.

- The writer upserts the rollup only for rows `insert ... on conflict do nothing returning`
  actually inserted; that is what makes a replayed batch a no-op. RETURNING needs SELECT on
  the returned columns and, under RLS, a SELECT policy the new rows pass. The grant is
  column-level and excludes event_id, so the ingest role still cannot enumerate events.
- ensure_partitions() runs `create table ... partition of`, which only the tables' owner may
  do. SECURITY DEFINER runs it as the owner; pinning search_path (pg_temp last) stops a caller
  from shadowing the objects it references with their own.

Revision ID: 0003
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0003"
down_revision: str | None = "0002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

UPGRADE: tuple[str, ...] = (
    "grant select (tenant_id, event_type, quantity, occurred_at) on usage_events to usage_ingest",
    "create policy ingest_returning on usage_events for select to usage_ingest using (true)",
    """
    alter function ensure_partitions(timestamptz, int)
        security definer set search_path = public, pg_temp
    """,
)


def upgrade() -> None:
    for statement in UPGRADE:
        op.execute(statement)


def downgrade() -> None:
    op.execute(
        "alter function ensure_partitions(timestamptz, int) security invoker reset search_path"
    )
    op.execute("drop policy ingest_returning on usage_events")
    op.execute(
        "revoke select (tenant_id, event_type, quantity, occurred_at) on usage_events"
        " from usage_ingest"
    )
