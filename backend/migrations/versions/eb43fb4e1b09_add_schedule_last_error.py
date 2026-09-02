"""add last_error and last_failure_at to schedules

Revision ID: eb43fb4e1b09
Revises: f3a9c7d15e2b
Create Date: 2026-09-02 00:00:00.000000

"""

from __future__ import annotations

from typing import TYPE_CHECKING

import sqlalchemy as sa
from alembic import op

if TYPE_CHECKING:
    from collections.abc import Sequence

revision: str = "eb43fb4e1b09"
down_revision: str | None = "f3a9c7d15e2b"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("schedules", sa.Column("last_error", sa.String(length=500), nullable=True))
    op.add_column(
        "schedules", sa.Column("last_failure_at", sa.DateTime(timezone=True), nullable=True)
    )


def downgrade() -> None:
    op.drop_column("schedules", "last_failure_at")
    op.drop_column("schedules", "last_error")
