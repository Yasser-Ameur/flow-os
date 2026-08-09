"""add checkpoint column to executions

Revision ID: c3b57f05cad4
Revises: bee63bd5c72b
Create Date: 2026-08-09 00:00:00.000000

"""

from __future__ import annotations

from typing import TYPE_CHECKING

import sqlalchemy as sa
from alembic import op

if TYPE_CHECKING:
    from collections.abc import Sequence

# revision identifiers, used by Alembic.
revision: str = "c3b57f05cad4"
down_revision: str | None = "bee63bd5c72b"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("executions", sa.Column("checkpoint", sa.JSON(), nullable=True))


def downgrade() -> None:
    op.drop_column("executions", "checkpoint")
