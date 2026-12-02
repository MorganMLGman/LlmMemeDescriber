"""initial schema

Revision ID: 001
Revises: 
Create Date: 2026-12-02 15:25:38.801097

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
import sqlmodel
import sqlmodel


# revision identifiers, used by Alembic.
revision: str = '001'
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table('appsetting',
    sa.Column('key', sqlmodel.sql.sqltypes.AutoString(length=100), nullable=False),
    sa.Column('value', sqlmodel.sql.sqltypes.AutoString(), nullable=False),
    sa.Column('updated_at', sa.DateTime(timezone=True), nullable=False),
    sa.PrimaryKeyConstraint('key')
    )
    op.create_table('auditlog',
    sa.Column('id', sa.Integer(), nullable=False),
    sa.Column('user_id', sqlmodel.sql.sqltypes.AutoString(), nullable=False),
    sa.Column('username', sqlmodel.sql.sqltypes.AutoString(), nullable=True),
    sa.Column('action', sqlmodel.sql.sqltypes.AutoString(), nullable=False),
    sa.Column('resource', sqlmodel.sql.sqltypes.AutoString(), nullable=True),
    sa.Column('resource_type', sqlmodel.sql.sqltypes.AutoString(), nullable=False),
    sa.Column('details', sqlmodel.sql.sqltypes.AutoString(), nullable=True),
    sa.Column('timestamp', sa.DateTime(timezone=True), nullable=False),
    sa.Column('ip_address', sqlmodel.sql.sqltypes.AutoString(), nullable=True),
    sa.Column('status', sqlmodel.sql.sqltypes.AutoString(), nullable=False),
    sa.PrimaryKeyConstraint('id')
    )
    op.create_index(op.f('ix_auditlog_action'), 'auditlog', ['action'], unique=False)
    op.create_index(op.f('ix_auditlog_resource'), 'auditlog', ['resource'], unique=False)
    op.create_index(op.f('ix_auditlog_timestamp'), 'auditlog', ['timestamp'], unique=False)
    op.create_index(op.f('ix_auditlog_user_id'), 'auditlog', ['user_id'], unique=False)
    op.create_index(op.f('ix_auditlog_username'), 'auditlog', ['username'], unique=False)
    op.create_table('basicauthuser',
    sa.Column('id', sa.Integer(), nullable=False),
    sa.Column('username', sqlmodel.sql.sqltypes.AutoString(), nullable=False),
    sa.Column('password_hash', sqlmodel.sql.sqltypes.AutoString(), nullable=False),
    sa.Column('enabled', sa.Boolean(), nullable=False),
    sa.Column('created_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('last_used_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('failed_attempts', sa.Integer(), nullable=False),
    sa.Column('locked_until', sa.DateTime(timezone=True), nullable=True),
    sa.PrimaryKeyConstraint('id')
    )
    op.create_index(op.f('ix_basicauthuser_enabled'), 'basicauthuser', ['enabled'], unique=False)
    op.create_index(op.f('ix_basicauthuser_username'), 'basicauthuser', ['username'], unique=True)
    op.create_table('duplicategroup',
    sa.Column('id', sa.Integer(), nullable=False),
    sa.Column('created_at', sa.DateTime(timezone=True), nullable=False),
    sa.PrimaryKeyConstraint('id')
    )
    op.create_table('meme',
    sa.Column('id', sqlmodel.sql.sqltypes.AutoString(length=64), nullable=False),
    sa.Column('filename', sqlmodel.sql.sqltypes.AutoString(), nullable=False),
    sa.Column('storage_key', sqlmodel.sql.sqltypes.AutoString(), nullable=False),
    sa.Column('content_type', sqlmodel.sql.sqltypes.AutoString(), nullable=False),
    sa.Column('size', sa.BigInteger(), nullable=False),
    sa.Column('category', sqlmodel.sql.sqltypes.AutoString(), nullable=True),
    sa.Column('description', sqlmodel.sql.sqltypes.AutoString(), nullable=True),
    sa.Column('keywords', sqlmodel.sql.sqltypes.AutoString(), nullable=True),
    sa.Column('text_in_image', sqlmodel.sql.sqltypes.AutoString(), nullable=True),
    sa.Column('status', sqlmodel.sql.sqltypes.AutoString(), nullable=False),
    sa.Column('attempts', sa.Integer(), nullable=False),
    sa.Column('last_error', sqlmodel.sql.sqltypes.AutoString(), nullable=True),
    sa.Column('last_attempt_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('created_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('updated_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('phash', sqlmodel.sql.sqltypes.AutoString(), nullable=True),
    sa.Column('is_false_positive', sa.Boolean(), nullable=False),
    sa.PrimaryKeyConstraint('id'),
    sa.UniqueConstraint('storage_key')
    )
    op.create_index(op.f('ix_meme_created_at'), 'meme', ['created_at'], unique=False)
    op.create_index(op.f('ix_meme_filename'), 'meme', ['filename'], unique=False)
    op.create_index(op.f('ix_meme_phash'), 'meme', ['phash'], unique=False)
    op.create_index(op.f('ix_meme_status'), 'meme', ['status'], unique=False)
    op.create_table('usertoken',
    sa.Column('id', sa.Integer(), nullable=False),
    sa.Column('user_id', sqlmodel.sql.sqltypes.AutoString(), nullable=False),
    sa.Column('name', sqlmodel.sql.sqltypes.AutoString(), nullable=False),
    sa.Column('token_hash', sqlmodel.sql.sqltypes.AutoString(), nullable=False),
    sa.Column('token_jti', sqlmodel.sql.sqltypes.AutoString(), nullable=True),
    sa.Column('created_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('last_used_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('expires_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('revoked', sa.Boolean(), nullable=False),
    sa.PrimaryKeyConstraint('id')
    )
    op.create_index(op.f('ix_usertoken_created_at'), 'usertoken', ['created_at'], unique=False)
    op.create_index(op.f('ix_usertoken_revoked'), 'usertoken', ['revoked'], unique=False)
    op.create_index(op.f('ix_usertoken_token_jti'), 'usertoken', ['token_jti'], unique=False)
    op.create_index(op.f('ix_usertoken_user_id'), 'usertoken', ['user_id'], unique=False)
    op.create_table('duplicate',
    sa.Column('id', sa.Integer(), nullable=False),
    sa.Column('meme_a', sqlmodel.sql.sqltypes.AutoString(length=64), nullable=False),
    sa.Column('meme_b', sqlmodel.sql.sqltypes.AutoString(length=64), nullable=False),
    sa.Column('is_false_positive', sa.Boolean(), nullable=False),
    sa.Column('created_at', sa.DateTime(timezone=True), nullable=False),
    sa.ForeignKeyConstraint(['meme_a'], ['meme.id'], ondelete='CASCADE'),
    sa.ForeignKeyConstraint(['meme_b'], ['meme.id'], ondelete='CASCADE'),
    sa.PrimaryKeyConstraint('id')
    )
    op.create_index(op.f('ix_duplicate_is_false_positive'), 'duplicate', ['is_false_positive'], unique=False)
    op.create_index(op.f('ix_duplicate_meme_a'), 'duplicate', ['meme_a'], unique=False)
    op.create_index(op.f('ix_duplicate_meme_b'), 'duplicate', ['meme_b'], unique=False)
    op.create_table('filesharetoken',
    sa.Column('id', sa.Integer(), nullable=False),
    sa.Column('meme_id', sqlmodel.sql.sqltypes.AutoString(length=64), nullable=False),
    sa.Column('token_hash', sqlmodel.sql.sqltypes.AutoString(), nullable=False),
    sa.Column('token_digest', sqlmodel.sql.sqltypes.AutoString(), nullable=True),
    sa.Column('created_by', sqlmodel.sql.sqltypes.AutoString(), nullable=False),
    sa.Column('created_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('expires_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('used_count', sa.Integer(), nullable=False),
    sa.ForeignKeyConstraint(['meme_id'], ['meme.id'], ondelete='CASCADE'),
    sa.PrimaryKeyConstraint('id')
    )
    op.create_index(op.f('ix_filesharetoken_created_by'), 'filesharetoken', ['created_by'], unique=False)
    op.create_index(op.f('ix_filesharetoken_expires_at'), 'filesharetoken', ['expires_at'], unique=False)
    op.create_index(op.f('ix_filesharetoken_meme_id'), 'filesharetoken', ['meme_id'], unique=False)
    op.create_index(op.f('ix_filesharetoken_token_digest'), 'filesharetoken', ['token_digest'], unique=False)
    op.create_table('memeduplicategroup',
    sa.Column('id', sa.Integer(), nullable=False),
    sa.Column('group_id', sa.Integer(), nullable=False),
    sa.Column('meme_id', sqlmodel.sql.sqltypes.AutoString(length=64), nullable=False),
    sa.Column('created_at', sa.DateTime(timezone=True), nullable=False),
    sa.ForeignKeyConstraint(['group_id'], ['duplicategroup.id'], ondelete='CASCADE'),
    sa.ForeignKeyConstraint(['meme_id'], ['meme.id'], ondelete='CASCADE'),
    sa.PrimaryKeyConstraint('id')
    )
    op.create_index(op.f('ix_memeduplicategroup_group_id'), 'memeduplicategroup', ['group_id'], unique=False)
    op.create_index(op.f('ix_memeduplicategroup_meme_id'), 'memeduplicategroup', ['meme_id'], unique=False)


def downgrade() -> None:
    op.drop_index(op.f('ix_memeduplicategroup_meme_id'), table_name='memeduplicategroup')
    op.drop_index(op.f('ix_memeduplicategroup_group_id'), table_name='memeduplicategroup')
    op.drop_table('memeduplicategroup')
    op.drop_index(op.f('ix_filesharetoken_token_digest'), table_name='filesharetoken')
    op.drop_index(op.f('ix_filesharetoken_meme_id'), table_name='filesharetoken')
    op.drop_index(op.f('ix_filesharetoken_expires_at'), table_name='filesharetoken')
    op.drop_index(op.f('ix_filesharetoken_created_by'), table_name='filesharetoken')
    op.drop_table('filesharetoken')
    op.drop_index(op.f('ix_duplicate_meme_b'), table_name='duplicate')
    op.drop_index(op.f('ix_duplicate_meme_a'), table_name='duplicate')
    op.drop_index(op.f('ix_duplicate_is_false_positive'), table_name='duplicate')
    op.drop_table('duplicate')
    op.drop_index(op.f('ix_usertoken_user_id'), table_name='usertoken')
    op.drop_index(op.f('ix_usertoken_token_jti'), table_name='usertoken')
    op.drop_index(op.f('ix_usertoken_revoked'), table_name='usertoken')
    op.drop_index(op.f('ix_usertoken_created_at'), table_name='usertoken')
    op.drop_table('usertoken')
    op.drop_index(op.f('ix_meme_status'), table_name='meme')
    op.drop_index(op.f('ix_meme_phash'), table_name='meme')
    op.drop_index(op.f('ix_meme_filename'), table_name='meme')
    op.drop_index(op.f('ix_meme_created_at'), table_name='meme')
    op.drop_table('meme')
    op.drop_table('duplicategroup')
    op.drop_index(op.f('ix_basicauthuser_username'), table_name='basicauthuser')
    op.drop_index(op.f('ix_basicauthuser_enabled'), table_name='basicauthuser')
    op.drop_table('basicauthuser')
    op.drop_index(op.f('ix_auditlog_username'), table_name='auditlog')
    op.drop_index(op.f('ix_auditlog_user_id'), table_name='auditlog')
    op.drop_index(op.f('ix_auditlog_timestamp'), table_name='auditlog')
    op.drop_index(op.f('ix_auditlog_resource'), table_name='auditlog')
    op.drop_index(op.f('ix_auditlog_action'), table_name='auditlog')
    op.drop_table('auditlog')
    op.drop_table('appsetting')
