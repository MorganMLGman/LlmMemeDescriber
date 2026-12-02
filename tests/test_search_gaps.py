"""Gaps in search coverage: re-syncing a changed meme, a damaged index, paging."""
import glob
import logging
import os

import pytest

from llm_memedescriber import search
from tests._helpers import make_meme


@pytest.fixture(autouse=True)
def index_dir(tmp_path, monkeypatch):
    monkeypatch.setattr(search, "INDEX_DIR", str(tmp_path / "index"))


def names(query, **kwargs):
    return [hit["filename"] for hit in search.search_memes(query, **kwargs)]


def test_syncing_a_changed_meme_replaces_its_entry_instead_of_adding_another():
    meme = make_meme("cat.png", description="sleepy tabby", status="pending")
    search.sync_meme_in_index(meme)
    assert names("tabby") == ["cat.png"]

    meme.description, meme.status = "grumpy siamese", "filled"
    search.sync_meme_in_index(meme)

    assert names("siamese") == ["cat.png"] and names("tabby") == []
    (hit,) = search.search_memes("siamese")
    assert hit["status"] == "filled" and hit["processed"] is True


def test_a_damaged_index_yields_no_results_and_an_error_in_the_log(caplog):
    search.sync_meme_in_index(make_meme("cat.png", description="sleepy tabby"))
    for segment in glob.glob(os.path.join(search.INDEX_DIR, "*.seg")):
        os.unlink(segment)  # the table of contents still names it

    with caplog.at_level(logging.ERROR, logger=search.logger.name):
        assert search.search_memes("tabby") == []

    assert "Search failed" in caplog.text


@pytest.fixture
def ten_cats():
    search.sync_memes_in_index([make_meme(f"cat{i}.png", description="cat") for i in range(10)])


def test_limit_and_offset_page_through_the_hits_without_overlap(ten_cats):
    pages = [names("cat", limit=4, offset=offset) for offset in (0, 4, 8)]

    assert [len(page) for page in pages] == [4, 4, 2]
    assert len({name for page in pages for name in page}) == 10


def test_an_offset_past_the_last_hit_is_an_empty_page(ten_cats):
    assert names("cat", limit=5, offset=10) == []


def test_a_limit_of_one_returns_exactly_the_best_hit(ten_cats):
    assert len(names("cat", limit=1)) == 1


@pytest.mark.parametrize("query", ["", " ", "a", " a "])
def test_a_query_shorter_than_two_characters_finds_nothing(ten_cats, query):
    assert search.search_memes(query) == []
