"""create payment_outbox_events table

Revision ID: 202612091600
Revises: 202609241900
Create Date: 2026-12-09 16:00:00

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = "202612091600"
down_revision: Union[str, None] = "202609241900"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "payment_outbox_events",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("topic", sa.String(length=255), nullable=False),
        sa.Column("payload", sa.Text(), nullable=False),
        sa.Column(
            "created_at", sa.DateTime(), server_default=sa.func.now(), nullable=False
        ),
        sa.Column("published_at", sa.DateTime(), nullable=True),
    )
    op.create_index(
        "ix_payment_outbox_events_unpublished",
        "payment_outbox_events",
        ["created_at"],
        unique=False,
        postgresql_where=sa.text("published_at IS NULL"),
    )


def downgrade() -> None:
    op.drop_index("ix_payment_outbox_events_unpublished", table_name="payment_outbox_events")
    op.drop_table("payment_outbox_events")
