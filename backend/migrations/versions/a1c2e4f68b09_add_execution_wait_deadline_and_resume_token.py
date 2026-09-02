"""add resume_deadline and resume_token to executions

Revision ID: a1c2e4f68b09
Revises: eb43fb4e1b09
Create Date: 2026-09-02 00:00:00.000000

"""

from __future__ import annotations

from typing import TYPE_CHECKING

import sqlalchemy as sa
from alembic import op

if TYPE_CHECKING:
    from collections.abc import Sequence

revision: str = "a1c2e4f68b09"
down_revision: str | None = "eb43fb4e1b09"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "executions", sa.Column("resume_deadline", sa.DateTime(timezone=True), nullable=True)
    )
    op.add_column("executions", sa.Column("resume_token", sa.String(length=128), nullable=True))


def downgrade() -> None:
    op.drop_column("executions", "resume_token")
    op.drop_column("executions", "resume_deadline")
