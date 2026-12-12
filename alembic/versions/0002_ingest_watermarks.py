"""Consumer watermarks, the source of the read API's `as_of` freshness signal.

Each Kafka partition's consumer records the newest `occurred_at` it has committed. The read
API reports min(watermark) as `as_of`: every event older than that is already queryable.
Not tenant data, so no row-level security.

Revision ID: 0002
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0002"
down_revision: str | None = "0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

UPGRADE: tuple[str, ...] = (
    """
    create table ingest_watermarks (
        topic      text        not null,
        partition  int         not null,
        watermark  timestamptz not null,
        updated_at timestamptz not null default now(),
        primary key (topic, partition)
    )
    """,
    "grant select, insert, update on ingest_watermarks to usage_ingest",
    "grant select on ingest_watermarks to usage_api",
)


def upgrade() -> None:
    for statement in UPGRADE:
        op.execute(statement)


def downgrade() -> None:
    op.execute("drop table ingest_watermarks")
