"""Thumbnails: made from the original, kept in the object store, sized from a fixed menu."""
import io

import pytest
from PIL import Image
from sqlmodel import Session

from llm_memedescriber import previews
from llm_memedescriber.layout import preview_key, snap_preview_size
from llm_memedescriber.object_store import StorageError
from llm_memedescriber.previews import get_preview, pregenerate_previews, render_preview
from tests._helpers import make_image, make_meme


def dimensions(jpeg: bytes):
    img = Image.open(io.BytesIO(jpeg))
    assert img.format == "JPEG"
    return img.size


@pytest.mark.parametrize("asked, snapped", [(1, 200), (200, 200), (201, 400), (400, 400), (500, 600), (800, 800), (801, 1200),
                                            (1200, 1200), (99999, 1200)])
def test_requested_sizes_snap_up_to_the_allowed_widths(asked, snapped):
    assert snap_preview_size(asked) == snapped


def test_a_large_image_is_scaled_down_keeping_its_proportions():
    wide = Image.new("RGB", (800, 400), "red")
    out = io.BytesIO()
    wide.save(out, format="PNG")

    assert dimensions(render_preview(out.getvalue(), False, 200)) == (200, 100)


def test_a_small_image_is_not_scaled_up():
    assert dimensions(render_preview(make_image(1, size=32), False, 400)) == (32, 32)


@pytest.mark.parametrize("mode", ["RGBA", "LA", "P", "L", "CMYK"])
def test_every_image_mode_ends_up_as_a_plain_jpeg(mode):
    img = Image.new(mode, (50, 50))
    out = io.BytesIO()
    img.save(out, format="PNG" if mode != "CMYK" else "TIFF")

    assert dimensions(render_preview(out.getvalue(), False, 400)) == (50, 50)


def test_a_video_preview_is_made_from_its_extracted_frame(monkeypatch):
    seen = {}

    def fake_extract(data, timestamp, label):
        seen.update(data=data, label=label)
        return make_image(3)
    monkeypatch.setattr(previews.media_tools, "extract_video_frame", fake_extract)

    assert dimensions(render_preview(b"video-bytes", True, 400, label="clip.mp4")) == (64, 64)
    assert seen == {"data": b"video-bytes", "label": "clip.mp4"}


@pytest.fixture
def meme(store):
    row = make_meme("pic.png")
    store.put(row.storage_key, make_image(1))
    return row


def test_the_first_request_makes_and_stores_the_thumbnail_and_later_ones_reuse_it(store, meme, monkeypatch):
    renders = []
    real = previews.render_preview
    monkeypatch.setattr(previews, "render_preview", lambda *a, **k: renders.append(1) or real(*a, **k))

    first = get_preview(store, meme, 400)
    second = get_preview(store, meme, 400)

    assert first == second and len(renders) == 1
    assert store.get(preview_key(meme.id, 400)) == first


def test_the_stored_key_uses_the_snapped_size(store, meme):
    get_preview(store, meme, 500)

    assert store.exists(preview_key(meme.id, 600)) and not store.exists(preview_key(meme.id, 500))


def test_a_missing_original_is_filenotfound(store):
    with pytest.raises(FileNotFoundError):
        get_preview(store, make_meme("ghost.png"), 400)


def test_a_failing_cache_write_still_returns_the_thumbnail(store, meme, monkeypatch):
    def broken_put(key, data, content_type=None):
        raise StorageError("read-only")
    monkeypatch.setattr(store, "put", broken_put)

    assert dimensions(get_preview(store, meme, 400)) == (64, 64)


def test_pregeneration_makes_only_the_missing_thumbnails(db_engine, store):
    ids = [make_meme(f"{i}.png").id for i in range(3)]
    with Session(db_engine) as session:
        for i in range(3):
            row = make_meme(f"{i}.png")
            store.put(row.storage_key, make_image(i))
            session.add(row)
        session.commit()
    get_preview(store, make_meme("0.png"), 400)  # already there

    made = pregenerate_previews(db_engine, store, workers=2)

    assert made == 2
    assert all(store.exists(preview_key(i, 400)) for i in ids)
    assert pregenerate_previews(db_engine, store, workers=2) == 0


def test_pregeneration_survives_a_meme_whose_file_is_broken(db_engine, store):
    good, broken = make_meme("good.png"), make_meme("broken.png")
    store.put(good.storage_key, make_image(1))
    store.put(broken.storage_key, b"not an image")
    with Session(db_engine) as session:
        session.add_all([good, broken])
        session.commit()

    assert pregenerate_previews(db_engine, store, workers=2) == 1
