"""Meme.apply_description: how a Gemini result (Polish keys) lands on the row."""
import datetime

import pytest

from tests._helpers import make_meme


@pytest.mark.parametrize("keywords, expected", [
    (["cat", "sofa"], "cat,sofa"),
    ("cat, sofa", "cat, sofa"),
], ids=["list-is-joined-with-commas", "string-is-kept-as-is"])
def test_keywords_given_as_a_list_or_a_string_are_stored_as_one_string(keywords, expected):
    meme = make_meme("a.png", keywords="old")

    meme.apply_description({"keywordy": keywords})

    assert meme.keywords == expected


@pytest.mark.parametrize("keywords", [None, 42, {"cat": 1}, [], ""], ids=["null", "number", "object", "empty-list", "empty-string"])
def test_keywords_of_any_other_type_leave_the_existing_ones(keywords):
    meme = make_meme("a.png", keywords="old")

    meme.apply_description({"keywordy": keywords})

    assert meme.keywords == "old"


def test_a_result_without_keywords_leaves_them_alone():
    meme = make_meme("a.png", keywords="old")

    meme.apply_description({})

    assert meme.keywords == "old"


def test_every_field_of_a_full_result_is_copied_and_the_meme_is_filled():
    meme = make_meme("a.png", status="pending")
    before = meme.updated_at

    meme.apply_description({"kategoria": "animals", "opis": "a cat on a sofa", "keywordy": ["cat"], "tekst": "hello"})

    assert (meme.category, meme.description, meme.keywords, meme.text_in_image) == ("animals", "a cat on a sofa", "cat", "hello")
    assert meme.status == "filled"
    assert meme.updated_at > before and meme.updated_at.tzinfo is datetime.timezone.utc


@pytest.mark.parametrize("empty", [None, ""])
def test_empty_values_do_not_wipe_what_the_meme_already_has(empty):
    meme = make_meme("a.png", category="old-cat", description="old-desc", text_in_image="old-text")

    meme.apply_description({"kategoria": empty, "opis": empty, "tekst": empty})

    assert (meme.category, meme.description, meme.text_in_image) == ("old-cat", "old-desc", "old-text")
    assert meme.status == "filled"
