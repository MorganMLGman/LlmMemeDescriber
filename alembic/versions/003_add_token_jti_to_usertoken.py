"""Add token_jti column to usertoken

Revision ID: 003_add_token_jti
Revises: 002_add_username
Create Date: 2026-12-01 00:00:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = '003_add_token_jti'
down_revision: Union[str, None] = '002_add_username'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Add usertoken.token_jti (a fresh database already has it from create_all)."""
    columns = [row[1] for row in op.get_bind().execute(sa.text("PRAGMA table_info(usertoken)"))]
    if not columns:
        return  # no usertoken table yet: create_all will build it with the column
    if "token_jti" not in columns:
        op.execute(sa.text("ALTER TABLE usertoken ADD COLUMN token_jti VARCHAR"))
    op.execute(sa.text("CREATE INDEX IF NOT EXISTS ix_usertoken_token_jti ON usertoken (token_jti)"))


def downgrade() -> None:
    """Remove usertoken.token_jti."""
    op.execute(sa.text("DROP INDEX IF EXISTS ix_usertoken_token_jti"))
    op.execute(sa.text("ALTER TABLE usertoken DROP COLUMN token_jti"))
