"""add cancel_requested_at to executions

Revision ID: f3a9c1d7e502
Revises: a1c2e4f68b09
Create Date: 2026-09-02 00:00:00.000001

"""

from __future__ import annotations

from typing import TYPE_CHECKING

import sqlalchemy as sa
from alembic import op

if TYPE_CHECKING:
    from collections.abc import Sequence

revision: str = "f3a9c1d7e502"
down_revision: str | None = "a1c2e4f68b09"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "executions", sa.Column("cancel_requested_at", sa.DateTime(timezone=True), nullable=True)
    )


def downgrade() -> None:
    op.drop_column("executions", "cancel_requested_at")
