"""add immutable execution workflow identity

Revision ID: e7d9c4a21f63
Revises: c3b57f05cad4
Create Date: 2026-08-20 00:00:00.000000

"""

from __future__ import annotations

from typing import TYPE_CHECKING

import sqlalchemy as sa
from alembic import op

if TYPE_CHECKING:
    from collections.abc import Sequence

revision: str = "e7d9c4a21f63"
down_revision: str | None = "c3b57f05cad4"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("executions", sa.Column("workflow_version", sa.Integer(), nullable=True))
    op.add_column("executions", sa.Column("workflow_snapshot", sa.JSON(), nullable=True))
    op.add_column(
        "executions",
        sa.Column(
            "schedule_sequence",
            sa.Integer(),
            nullable=False,
            server_default="0",
        ),
    )


def downgrade() -> None:
    op.drop_column("executions", "schedule_sequence")
    op.drop_column("executions", "workflow_snapshot")
    op.drop_column("executions", "workflow_version")
