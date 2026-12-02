import pytest
from sqlmodel import Session, select

from llm_memedescriber import config
from llm_memedescriber.db import init_db, get_stats, postgres_url
from llm_memedescriber.models import Meme
from tests._helpers import make_meme


def test_init_db_migrates_an_empty_database_and_returns_a_usable_engine(make_database):
    eng = init_db(make_database(migrated=False))

    with Session(eng) as s:
        s.add(make_meme('f.db'))
        s.commit()
        assert s.exec(select(Meme)).one().filename == 'f.db'

    eng.dispose()


def test_init_db_without_any_url_says_what_is_missing(monkeypatch):
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("PUBLIC_MODE", "true")
    monkeypatch.setattr(config, "_settings_cache", None)

    with pytest.raises(RuntimeError, match="DATABASE_URL"):
        init_db()


def test_init_db_reads_the_url_from_the_database_url_setting(make_database, monkeypatch):
    monkeypatch.setenv("DATABASE_URL", make_database(migrated=False))
    monkeypatch.setenv("PUBLIC_MODE", "true")
    monkeypatch.setattr(config, "_settings_cache", None)

    eng = init_db()

    with Session(eng) as s:
        assert s.exec(select(Meme)).all() == []
    eng.dispose()


@pytest.mark.parametrize("given, expected", [
    ("postgresql://u:p@h:5432/d", "postgresql+psycopg://u:p@h:5432/d"),
    ("postgres://u:p@h/d", "postgresql+psycopg://u:p@h/d"),
    ("postgresql+psycopg://u:p@h/d", "postgresql+psycopg://u:p@h/d"),
])
def test_postgres_url_selects_the_psycopg_3_driver(given, expected):
    assert postgres_url(given) == expected


def test_get_stats_computes_aggregates(db_session: Session):
    s = db_session
    items = [
        make_meme('a.png', status='filled'),
        make_meme('b.png', status='filled'),
        make_meme('c.png', status='pending'),
        make_meme('d.png', status='failed'),
        make_meme('e.png', status='unsupported'),
    ]
    for m in items:
        s.add(m)
    s.commit()

    stats = get_stats(s)
    assert stats['total'] == 5
    assert stats['filled'] == 2
    assert stats['pending'] == 1
    assert stats['failed'] == 1
    assert stats['unsupported'] == 1
    # completion percent = 2/5 = 40.0
    assert stats['completion_percent'] == 40.0


def test_get_stats_zero_total_returns_zero(db_session: Session):
    s = db_session
    stats = get_stats(s)
    assert stats['total'] == 0
    assert stats['completion_percent'] == 0
