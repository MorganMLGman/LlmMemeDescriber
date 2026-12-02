import os
from typing import Optional

from sqlmodel import SQLModel, Session, create_engine, select
from sqlalchemy import text, func
from alembic.config import Config
from alembic import command
import logging

logger = logging.getLogger(__name__)

from .models import Meme


def run_migrations(database_url: str):
    """Bring the schema to the latest Alembic revision. Raises on failure: running on a stale schema is worse than not starting."""
    package_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    alembic_cfg = Config(os.path.join(package_dir, "alembic.ini"))
    alembic_cfg.set_main_option("script_location", os.path.join(package_dir, "alembic"))
    alembic_cfg.set_main_option("sqlalchemy.url", database_url.replace("%", "%%"))  # ConfigParser interpolation

    logger.info("Running Alembic migrations to HEAD...")
    try:
        command.upgrade(alembic_cfg, "head")
    except Exception:
        logger.exception("Database migration failed")
        raise
    logger.info("Database migrations completed successfully")


def init_db(database_url: str = "sqlite:////data/memes.db"):
    """Create and return SQLAlchemy engine. Creates all tables on startup."""
    try:
        if database_url.startswith("sqlite:///"):
            file_path = database_url[len("sqlite:///"):]
            dirpath = os.path.dirname(file_path)
            if dirpath and not os.path.exists(dirpath):
                os.makedirs(dirpath, exist_ok=True)
    except Exception:
        pass

    # Increase timeout for SQLite to handle concurrent access better
    connect_args = {"check_same_thread": False, "timeout": 30}
    engine = create_engine(database_url, echo=False, connect_args=connect_args)
    
    try:
        with engine.connect() as conn:
            conn.execute(text("PRAGMA journal_mode=WAL"))
            conn.execute(text("PRAGMA synchronous=NORMAL"))
            conn.execute(text("PRAGMA temp_store=MEMORY"))
    except Exception as e:
        logger.debug("Unable to set SQLite pragmas: %s", e)

    # Create all tables (for fresh databases)
    SQLModel.metadata.create_all(engine)

    # Run Alembic migrations
    run_migrations(database_url)

    # Repair rows written with '' instead of NULL for these datetime columns
    try:
        with engine.begin() as conn:
            conn.execute(text("UPDATE basicauthuser SET last_used_at = NULL WHERE last_used_at = ''"))
            conn.execute(text("UPDATE basicauthuser SET locked_until = NULL WHERE locked_until = ''"))
    except Exception as e:
        logger.warning("Unable to repair empty datetime values in basicauthuser: %s", e)

    logger.info("Database initialization complete")
    return engine


def get_meme_by_filename(session: Session, filename: str) -> Optional[Meme]:
    """Get a single meme by filename."""
    return session.exec(select(Meme).where(Meme.filename == filename)).first()


def get_stats(session: Session) -> dict:
    """Get aggregated statistics for all memes (excluding removed).
    
    Returns dict with keys: total, filled, pending, failed, unsupported, completion_percent
    """
    
    statement = select(
        Meme.status,
        func.count(Meme.id).label("count")
    ).where(Meme.status != 'removed').group_by(Meme.status)
    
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


