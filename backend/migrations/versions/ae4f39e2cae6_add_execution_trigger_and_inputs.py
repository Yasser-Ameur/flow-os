"""add trigger and inputs columns to executions

Revision ID: ae4f39e2cae6
Revises: c188bb23a9b1
Create Date: 2026-09-02 00:00:00.000000

"""

from __future__ import annotations

from typing import TYPE_CHECKING

import sqlalchemy as sa
from alembic import op

if TYPE_CHECKING:
    from collections.abc import Sequence

# revision identifiers, used by Alembic.
revision: str = "ae4f39e2cae6"
down_revision: str | None = "c188bb23a9b1"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "executions",
        sa.Column("trigger", sa.String(length=32), nullable=False, server_default="manual"),
    )
    op.add_column("executions", sa.Column("inputs", sa.JSON(), nullable=True))


def downgrade() -> None:
    op.drop_column("executions", "inputs")
    op.drop_column("executions", "trigger")
