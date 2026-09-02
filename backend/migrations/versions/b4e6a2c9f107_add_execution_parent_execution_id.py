"""add parent_execution_id to executions

Revision ID: b4e6a2c9f107
Revises: f3a9c1d7e502
Create Date: 2026-09-02 00:00:00.000002

"""

from __future__ import annotations

from typing import TYPE_CHECKING

import sqlalchemy as sa
from alembic import op

if TYPE_CHECKING:
    from collections.abc import Sequence

revision: str = "b4e6a2c9f107"
down_revision: str | None = "f3a9c1d7e502"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("executions", sa.Column("parent_execution_id", sa.Uuid(), nullable=True))
    op.create_index(
        "ix_executions_parent_execution_id",
        "executions",
        ["parent_execution_id"],
    )


def downgrade() -> None:
    op.drop_index("ix_executions_parent_execution_id", table_name="executions")
    op.drop_column("executions", "parent_execution_id")
