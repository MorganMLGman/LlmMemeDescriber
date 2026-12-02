import os
from typing import Optional

from sqlmodel import Session, create_engine, select
from sqlalchemy import func, text
from sqlalchemy.pool import NullPool
from alembic.config import Config
from alembic import command
import logging

logger = logging.getLogger(__name__)

from .config import load_settings
from .constants import DB_POOL_OVERFLOW, DB_POOL_SIZE, MIGRATION_LOCK_KEY
from .models import Meme


def run_migrations(database_url: str):
    """Bring the schema to the latest Alembic revision. Raises on failure: running on a stale schema is worse than not starting."""
    package_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    alembic_cfg = Config(os.path.join(package_dir, "alembic.ini"))
    alembic_cfg.set_main_option("script_location", os.path.join(package_dir, "alembic"))
    alembic_cfg.set_main_option("sqlalchemy.url", postgres_url(database_url).replace("%", "%%"))  # ConfigParser interpolation

    logger.info("Running Alembic migrations to HEAD...")
    # Instances starting together must not run the same migration at once: the first one migrates, the rest wait
    # for it and then find nothing to do. The lock is session-level on a connection of its own.
    lock = create_engine(postgres_url(database_url), poolclass=NullPool).connect().execution_options(isolation_level="AUTOCOMMIT")
    try:
        lock.execute(text("SELECT pg_advisory_lock(:key)"), {"key": MIGRATION_LOCK_KEY})
        try:
            command.upgrade(alembic_cfg, "head")
        except Exception:
            logger.exception("Database migration failed")
            raise
    finally:
        lock.close()  # closing the session releases the lock
    logger.info("Database migrations completed successfully")


def postgres_url(database_url: str) -> str:
    """Select the psycopg 3 driver; a bare `postgresql://` would make SQLAlchemy look for psycopg2."""
    for bare in ("postgresql://", "postgres://"):
        if database_url.startswith(bare):
            return "postgresql+psycopg://" + database_url[len(bare):]
    return database_url


def create_db_engine(database_url: str):
    """Engine for the application.

    Connections are checked before use (the server can restart or drop idle ones) and every session runs in UTC, so
    timestamptz values come back as UTC and a naive datetime is read as UTC whatever the server's default is.
    A handler that holds a connection and calls `audit()` needs a second one (known debt, see AGENTS.md); 20 + 20 covers
    about twenty such requests at once, not every request thread.
    """
    return create_engine(postgres_url(database_url), echo=False, pool_pre_ping=True, pool_recycle=1800,
                         pool_size=DB_POOL_SIZE, max_overflow=DB_POOL_OVERFLOW,
                         connect_args={"options": "-c timezone=utc"})


def init_db(database_url: Optional[str] = None):
    """Migrate the database to the latest schema and return an engine for it.

    The URL is `database_url`, else the DATABASE_URL setting. Alembic is the only thing that creates tables.
    """
    if database_url is None:
        configured = load_settings().database_url
        if configured is None:
            raise RuntimeError("DATABASE_URL is not configured (e.g. postgresql://user:password@host:5432/memes)")
        database_url = configured.get_secret_value()
    database_url = postgres_url(database_url)

    run_migrations(database_url)
    engine = create_db_engine(database_url)
    logger.info("Database initialization complete")
    return engine


def get_stats(session: Session) -> dict:
    """Get aggregated statistics for all memes.
    
    Returns dict with keys: total, filled, pending, failed, unsupported, completion_percent
    """
    
    statement = select(
        Meme.status,
        func.count(Meme.id).label("count")
    ).group_by(Meme.status)
    
    results = session.exec(statement).all()
    stats = {
        'total': 0,
        'filled': 0,
        'pending': 0,
        'failed': 0,
        'unsupported': 0,
    }
    
    for status, count in results:
        stats['total'] += count
        if status == 'filled':
            stats['filled'] = count
        elif status == 'pending':
            stats['pending'] = count
        elif status == 'failed':
            stats['failed'] = count
        elif status == 'unsupported':
            stats['unsupported'] = count
    
    stats['completion_percent'] = round(stats['filled'] / stats['total'] * 100, 1) if stats['total'] > 0 else 0
    
    return stats


