"""Add token_digest column to filesharetoken

Revision ID: 004_add_share_digest
Revises: 003_add_token_jti
Create Date: 2026-12-02 00:00:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = '004_add_share_digest'
down_revision: Union[str, None] = '003_add_token_jti'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Add filesharetoken.token_digest (a fresh database already has it from create_all)."""
    columns = [row[1] for row in op.get_bind().execute(sa.text("PRAGMA table_info(filesharetoken)"))]
    if not columns:
        return  # no table yet: create_all will build it with the column
    if "token_digest" not in columns:
        op.execute(sa.text("ALTER TABLE filesharetoken ADD COLUMN token_digest VARCHAR"))
    op.execute(sa.text("CREATE INDEX IF NOT EXISTS ix_filesharetoken_token_digest ON filesharetoken (token_digest)"))


def downgrade() -> None:
    """Remove filesharetoken.token_digest."""
    op.execute(sa.text("DROP INDEX IF EXISTS ix_filesharetoken_token_digest"))
    op.execute(sa.text("ALTER TABLE filesharetoken DROP COLUMN token_digest"))
