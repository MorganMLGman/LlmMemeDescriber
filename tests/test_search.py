import os
import shutil
from whoosh.filedb.filestore import FileStorage

import pytest

from llm_memedescriber import search
from contextlib import nullcontext

from tests._helpers import make_meme, meme_id


@pytest.fixture(autouse=True)
def ensure_filestorage_has_has_index(monkeypatch):
    class FSWrapper:
        def __init__(self, path):
            self._path = str(path)
            self._fs = FileStorage(self._path)
        def has_index(self):
            if hasattr(self._fs, 'index_exists'):
                return self._fs.index_exists()
            try:
                self._fs.open_index()
                return True
            except Exception:
                return False
        def create_index(self, schema):
            return self._fs.create_index(schema)
        def open_index(self):
            return self._fs.open_index()
    monkeypatch.setattr(search, 'FileStorage', FSWrapper)
    yield


def test_get_schema_has_expected_fields():
    schema = search.get_schema()
    fields = set(schema.names())
    assert 'id' in fields
    assert 'filename' in fields
    assert 'description' in fields
    assert 'category' in fields
    assert 'keywords' in fields


def test_init_index_creates_and_reopens(tmp_path, monkeypatch):
    idx = tmp_path / 'whooshidx'
    monkeypatch.setattr(search, 'INDEX_DIR', str(idx))

    search.init_index()
    storage = search.FileStorage(str(idx))
    assert storage.has_index()

    search.init_index()




def test_rebuild_index_indexes_memes(tmp_path, db_session):
    idx = tmp_path / 'whooshidx'
    if idx.exists():
        shutil.rmtree(idx)
    os.makedirs(idx, exist_ok=True)

    memes = [make_meme('f1.png', description='findme one', status='filled'),
             make_meme('f2.png', description='other', status='filled')]

    import llm_memedescriber.search as s_mod
    s_mod.INDEX_DIR = str(idx)

    with nullcontext(db_session) as sess:
        for m in memes:
            sess.add(m)
        sess.commit()
        eng = sess.get_bind()
        search.rebuild_index(eng)

    res = search.search_memes('findme')
    assert any('findme' in (m['description'] or '') or m['filename'] == 'f1.png' for m in res)


def test_rebuild_index_handles_rmtree_failure(tmp_path, monkeypatch, db_session):
    idx = tmp_path / 'whooshidx'
    os.makedirs(idx, exist_ok=True)

    monkeypatch.setattr(shutil, 'rmtree', lambda p: (_ for _ in ()).throw(RuntimeError('boom')))

    with nullcontext(db_session) as sess:
        # no memes to add
        eng = sess.get_bind()
        search.rebuild_index(eng)


def test_search_memes_short_query_returns_empty():
    assert search.search_memes('a') == []


def test_search_memes_no_index_returns_empty(tmp_path, monkeypatch):
    idx = tmp_path / 'whooshidx'
    monkeypatch.setattr(search, 'INDEX_DIR', str(idx))
    if idx.exists():
        shutil.rmtree(idx)

    assert search.search_memes('querytext') == []


def test_search_memes_parse_error_fallback(tmp_path, monkeypatch, db_session):
    idx = tmp_path / 'whooshidx'
    monkeypatch.setattr(search, 'INDEX_DIR', str(idx))

    memes = [make_meme('f1.png', description='alpha beta', status='filled')]
    import llm_memedescriber.search as s_mod
    s_mod.INDEX_DIR = str(idx)

    with nullcontext(db_session) as sess:
        for m in memes:
            sess.add(m)
        sess.commit()
        eng = sess.get_bind()
        search.rebuild_index(eng)

    class BadParser:
        def __init__(self, *args, **kwargs):
            pass
        def parse(self, text):
            raise RuntimeError('parse fail')

    monkeypatch.setattr(search, 'MultifieldParser', BadParser)

    res = search.search_memes('alpha')
    assert len(res) >= 1
    assert any(r['filename'] == 'f1.png' for r in res)


def test_search_memes_top_level_exception_returns_empty(monkeypatch, tmp_path):
    idx = tmp_path / 'whooshidx'
    monkeypatch.setattr(search, 'INDEX_DIR', str(idx))

    class BadStorage(search.FileStorage):
        def open_index(self):
            raise RuntimeError('broken')

    monkeypatch.setattr(search, 'FileStorage', BadStorage)

    assert search.search_memes('anything') == []


def test_add_and_remove_meme_to_index(tmp_path):
    idx = tmp_path / 'whooshidx'
    search.INDEX_DIR = str(idx)

    meme = make_meme('x.png', description='desc', status='filled')
    search.add_meme_to_index(meme)

    res = search.search_memes('desc')
    assert [r['id'] for r in res if r['filename'] == 'x.png'] == [meme.id]

    search.remove_meme_from_index(meme.id)
    res2 = search.search_memes('desc')
    assert not any(r.get('id') == meme.id for r in res2)


def _fake_fs(called):
    class FakeWriter:
        def __init__(self, fail):
            self.cancel_called = False
            self.fail = fail
        def add_document(self, **kwargs):
            if self.fail:
                raise RuntimeError('add fail')
        def commit(self):
            pass
        def cancel(self):
            self.cancel_called = True

    class FakeIndex:
        def writer(self):
            w = FakeWriter(called.get('fail', False))
            called['writer'] = w
            return w

    class FakeFS:
        def __init__(self, path):
            pass
        def create_index(self, schema):
            return FakeIndex()
    return FakeFS


def test_rebuild_index_writer_cancel_on_exception(monkeypatch, caplog, db_session):
    caplog.set_level('ERROR')
    called = {'fail': True}
    monkeypatch.setattr(search, 'FileStorage', _fake_fs(called))

    with nullcontext(db_session) as sess:
        sess.add(make_meme('a.png', description='x', status='filled'))
        sess.commit()
        with pytest.raises(RuntimeError):
            search.rebuild_index(sess.get_bind())

    assert called['writer'].cancel_called is True
    assert any('Failed to rebuild index' in r.message for r in caplog.records)


def test_rebuild_index_keeps_the_old_index_when_the_database_read_fails(monkeypatch, tmp_path, caplog):
    caplog.set_level('ERROR')
    idx = tmp_path / 'whooshidx'
    monkeypatch.setattr(search, 'INDEX_DIR', str(idx))
    search.add_meme_to_index(make_meme('old.png', description='precious', status='filled'))

    from contextlib import contextmanager
    @contextmanager
    def fake_scope(engine):
        class BadSession:
            def exec(self, *args, **kwargs):
                raise RuntimeError('db fail')
        yield BadSession()
    monkeypatch.setattr(search, 'session_scope', fake_scope)

    with pytest.raises(RuntimeError):
        search.rebuild_index(object())

    assert [r['filename'] for r in search.search_memes('precious')] == ['old.png']
    assert any('Failed to rebuild index' in r.message for r in caplog.records)


def test_rebuild_index_does_not_hold_the_write_lock_while_reading_the_database(monkeypatch):
    from contextlib import contextmanager
    import threading
    other_thread_could_lock = []

    @contextmanager
    def spying_scope(engine):
        def try_lock():
            got = search._write_lock.acquire(blocking=False)
            if got:
                search._write_lock.release()
            other_thread_could_lock.append(got)
        probe = threading.Thread(target=try_lock)
        probe.start()
        probe.join()
        raise RuntimeError('stop after the check')
        yield
    monkeypatch.setattr(search, 'session_scope', spying_scope)

    with pytest.raises(RuntimeError):
        search.rebuild_index(object())

    assert other_thread_could_lock == [True]


def test_add_and_remove_meme_uses_open_index(tmp_path):
    idx = tmp_path / 'whooshidx'
    import llm_memedescriber.search as s_mod
    s_mod.INDEX_DIR = str(idx)
    s_mod.init_index()

    meme = make_meme('open.png', description='open-index', status='filled')

    search.add_meme_to_index(meme)
    res = search.search_memes('open-index')
    assert any(r['filename'] == 'open.png' for r in res)

    search.remove_meme_from_index(meme.id)
    res2 = search.search_memes('open-index')
    assert not any(r.get('id') == meme.id for r in res2)


def test_add_meme_to_index_handles_storage_exception(monkeypatch, tmp_path, caplog):
    class BadFS:
        def __init__(self, path):
            pass
        def has_index(self):
            return False
        def create_index(self, schema):
            raise RuntimeError('create fail')
    monkeypatch.setattr(search, 'FileStorage', BadFS)

    meme = make_meme('bad.png', description='x', status='filled')
    caplog.set_level('WARNING')
    search.add_meme_to_index(meme)
    assert any('Failed to add meme to index' in r.message for r in caplog.records)


def test_remove_meme_from_index_handles_writer_exception(monkeypatch, tmp_path, caplog):
    class BadWriter:
        def delete_by_term(self, name, val):
            raise RuntimeError('delete fail')
        def commit(self):
            raise RuntimeError('commit fail')
    class FakeIndex:
        def writer(self):
            return BadWriter()
    class BadFS:
        def __init__(self, path):
            pass
        def open_index(self):
            return FakeIndex()
    monkeypatch.setattr(search, 'FileStorage', BadFS)

    caplog.set_level('WARNING')
    search.remove_meme_from_index(meme_id('anything'))
    # With new try/except implementation, exceptions are caught and logged as warning
    assert any('Failed to remove meme from index' in r.message for r in caplog.records)


def test_bare_query_matches_title_description_category_tags_and_image_text(monkeypatch, tmp_path, db_session):
    monkeypatch.setattr(search, 'INDEX_DIR', str(tmp_path / 'idx'))
    rows = [
        make_meme('zebra.png', description='plain', category='cat0', keywords='k0', status='filled'),
        make_meme('b.png', description='giraffe here', category='cat1', keywords='k1', status='filled'),
        make_meme('c.png', description='plain', category='wildlife', keywords='k2', status='filled'),
        make_meme('d.png', description='plain', category='cat3', keywords='tagword,other', status='filled'),
        make_meme('e.png', description='plain', category='cat4', keywords='k4', text_in_image='caption', status='filled'),
    ]
    for row in rows:
        db_session.add(row)
    db_session.commit()
    search.rebuild_index(db_session.get_bind())

    def names(query):
        return {r['filename'] for r in search.search_memes(query)}

    assert names('zebra') == {'zebra.png'}
    assert names('giraffe') == {'b.png'}
    assert names('wildlife') == {'c.png'}
    assert names('tagword') == {'d.png'}
    assert names('caption') == {'e.png'}
