"""Whoosh full-text search indexing and querying for memes."""

import os
import shutil
import logging
import threading
from typing import List, NamedTuple
from whoosh.filedb.filestore import FileStorage
from whoosh.analysis import LowercaseFilter, RegexTokenizer
from whoosh.fields import Schema, TEXT, ID, KEYWORD
from whoosh.qparser import MultifieldParser, OrGroup
from whoosh.query import And, Term
from .db_helpers import session_scope
from .models import Meme
from .constants import INDEX_DIR
from sqlmodel import select

logger = logging.getLogger(__name__)

# Whoosh allows one writer at a time (a second one fails with LockError), and the worker describes files in
# several threads. One process owns the index, so a process-wide lock is enough.
_write_lock = threading.RLock()

# The default analyzer keeps "my_cat.png" as one token; splitting on everything but letters and digits makes
# "cat" find it. Old indexes are rebuilt at startup, so changing the analyzer needs no migration.
_FILENAME_ANALYZER = RegexTokenizer(r"[^\W_]+") | LowercaseFilter()


def get_schema() -> Schema:
    """Define Whoosh schema for memes."""
    return Schema(
        id=ID(stored=True),
        filename=TEXT(stored=True, field_boost=2.0, analyzer=_FILENAME_ANALYZER),
        description=TEXT(stored=True),
        category=TEXT(stored=True, field_boost=1.5),
        keywords=TEXT(stored=True, field_boost=1.5),
        text_in_image=TEXT(stored=True),
        status=KEYWORD(stored=True),
        processed=KEYWORD(stored=True),
    )

def init_index() -> None:
    """Initialize or open the search index."""
    os.makedirs(INDEX_DIR, exist_ok=True)
    schema = get_schema()
    storage = FileStorage(INDEX_DIR)
    
    try:
        storage.open_index()
        logger.info("Opening existing Whoosh index at %s", INDEX_DIR)
    except Exception:
        logger.info("Creating new Whoosh index at %s", INDEX_DIR)
        storage.create_index(schema)


def rebuild_index(engine) -> None:
    """Rebuild the search index from database.

    The database is read first and the write lock is taken only afterwards, so the lock is never held while
    waiting for a DB connection; if the read fails, the existing index is left alone.
    """
    logger.info("Rebuilding Whoosh search index...")
    try:
        with session_scope(engine) as session:
            documents = [_document(m) for m in session.exec(select(Meme)).all()]
    except Exception as e:
        logger.exception("Failed to rebuild index: %s", e)
        raise

    with _write_lock:
        os.makedirs(INDEX_DIR, exist_ok=True)
        schema = get_schema()

        if os.path.exists(INDEX_DIR):
            try:
                shutil.rmtree(INDEX_DIR)
                logger.debug("Removed old index directory")
            except Exception as e:
                logger.warning("Failed to remove old index directory: %s", e)

        os.makedirs(INDEX_DIR, exist_ok=True)
        ix = FileStorage(INDEX_DIR).create_index(schema)
        writer = ix.writer()
        try:
            for document in documents:
                writer.add_document(**document)
            writer.commit()
            logger.info("Indexed %d memes", len(documents))
        except Exception as e:
            logger.exception("Failed to rebuild index: %s", e)
            writer.cancel()
            raise


def _document(meme: Meme) -> dict:
    """Plain snapshot of the indexed fields, taken while the (possibly expired) ORM object is still usable."""
    return dict(
        id=meme.id,
        filename=meme.filename or '',
        description=meme.description or '',
        category=meme.category or '',
        keywords=meme.keywords or '',
        text_in_image=meme.text_in_image or '',
        status=meme.status,
        processed='true' if meme.status == 'filled' else 'false',
    )


def add_meme_to_index(meme: Meme) -> None:
    """Add or update a meme in the search index."""
    sync_memes_in_index([meme])


def remove_meme_from_index(meme_id: int) -> None:
    """Remove a meme from the search index."""
    _write_index([], [str(meme_id)])


def remove_memes_from_index(meme_ids) -> None:
    """Remove several memes from the search index with a single writer."""
    _write_index([], [str(i) for i in meme_ids])


def sync_meme_in_index(meme: Meme) -> None:
    """Make the index reflect `meme`."""
    sync_memes_in_index([meme])


class IndexUpdate(NamedTuple):
    documents: List[dict]
    remove_ids: List[str]


def sync_memes_in_index(memes) -> None:
    """Make the index reflect `memes` with a single writer (one commit however many there are)."""
    apply_index_update(prepare_index_update(memes))


def apply_index_update(update: IndexUpdate) -> None:
    _write_index(update.documents, update.remove_ids)


def prepare_index_update(memes) -> IndexUpdate:
    """Snapshot what the index needs for `memes`, so the caller can do so before its commit (no lazy reloads of
    expired objects afterwards) and apply it after.

    A meme whose attributes can no longer be read (e.g. deleted by a concurrent request) is skipped; the startup
    rebuild is the safety net.
    """
    documents = []
    for meme in memes:
        try:
            documents.append(_document(meme))
        except Exception as e:
            logger.warning("Skipping a meme in the search index update: %s", e)
    return IndexUpdate(documents, [])


def _write_index(documents: List[dict], remove_ids: List[str]) -> None:
    """Apply index changes under the write lock. Never raises: a broken index must not break the operation."""
    if not documents and not remove_ids:
        return
    what = "add meme to" if documents else "remove meme from"
    with _write_lock:
        writer = None
        try:
            storage = FileStorage(INDEX_DIR)
            try:
                ix = storage.open_index()
            except Exception:
                if not documents:
                    logger.debug("Search index not found, nothing to remove")
                    return
                os.makedirs(INDEX_DIR, exist_ok=True)
                ix = storage.create_index(get_schema())

            writer = ix.writer()
            for meme_id in remove_ids:
                writer.delete_by_term('id', meme_id)
            for document in documents:
                writer.delete_by_term('id', document['id'])
                writer.add_document(**document)
            writer.commit()
            logger.debug("Search index updated: %d added/updated, %d removed", len(documents), len(remove_ids))
        except Exception as e:
            logger.warning("Failed to %s index: %s", what, e)
            if writer is not None:
                try:
                    writer.cancel()  # releases Whoosh's on-disk write lock
                except Exception:
                    pass


def search_memes(query_text: str, limit: int = 50, offset: int = 0) -> List[dict]:
    """
    Search memes using Whoosh full-text search.
    
    Supports:
    - Phrase search: "text phrase"
    - Boolean operators: AND, OR, NOT
    - Prefix search: mem*
    - Fuzzy search: meme~
    
    Args:
        query_text: Search query string
        limit: Maximum results to return
        offset: Results offset for pagination
    
    Returns:
        List of matching meme documents
    """
    if not query_text or len(query_text.strip()) < 2:
        return []
    
    try:
        storage = FileStorage(INDEX_DIR)
        try:
            ix = storage.open_index()
        except Exception:
            logger.warning("Search index not found")
            return []
        
        ix = storage.open_index()
        searcher = ix.searcher()
        
        # A bare term matches title, description, category, tags and text in the image; `field:term` still targets one field.
        parser = MultifieldParser(
            ["filename", "description", "category", "keywords", "text_in_image"],
            schema=ix.schema,
            group=OrGroup,
        )
        
        try:
            query = parser.parse(query_text)
        except Exception as e:
            logger.debug("Query parse error (fallback to simple search): %s", e)
            terms = [
                Term("filename", word) | Term("description", word) |
                Term("category", word) | Term("keywords", word) |
                Term("text_in_image", word)
                for word in query_text.split()
            ]
            query = And(terms) if terms else Term("description", query_text)
        
        results = searcher.search(query, limit=limit + offset)
        results.fragmenter.charlimit = None
        
        memes = []
        for i, result in enumerate(results[offset : offset + limit]):
            memes.append({
                'id': result['id'],
                'filename': result['filename'],
                'description': result.get('description', ''),
                'category': result.get('category', ''),
                'keywords': result.get('keywords', ''),
                'text_in_image': result.get('text_in_image', ''),
                'status': result.get('status', 'unknown'),
                'processed': result.get('processed', 'false') == 'true',
                'score': result.score,
            })
        
        searcher.close()
        logger.debug("Search for '%s' returned %d results", query_text, len(memes))
        return memes
        
    except Exception as e:
        logger.exception("Search failed: %s", e)
        return []
