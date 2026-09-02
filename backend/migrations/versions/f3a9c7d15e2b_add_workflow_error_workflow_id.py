"""add error_workflow_id column to workflows

Revision ID: f3a9c7d15e2b
Revises: ae4f39e2cae6
Create Date: 2026-09-02 00:00:00.000000

"""

from __future__ import annotations

from typing import TYPE_CHECKING

import sqlalchemy as sa
from alembic import op

if TYPE_CHECKING:
    from collections.abc import Sequence

# revision identifiers, used by Alembic.
revision: str = "f3a9c7d15e2b"
down_revision: str | None = "ae4f39e2cae6"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "workflows",
        sa.Column("error_workflow_id", sa.Uuid(), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("workflows", "error_workflow_id")
