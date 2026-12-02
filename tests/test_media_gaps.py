"""stream_meme: what a client is told for each way the store can fail."""
import pytest
from fastapi import HTTPException

from llm_memedescriber.media import stream_meme
from llm_memedescriber.object_store import StorageError
from tests._helpers import RecordingStore, make_meme


class StreamFails(RecordingStore):
    def __init__(self, root, error):
        super().__init__(root)
        self.error = error

    def stream(self, key, chunk_size=1024):
        raise self.error


@pytest.mark.parametrize("error, status, detail", [
    (FileNotFoundError("gone"), 404, "File not found in storage"),
    (StorageError("backend down"), 503, "Storage error"),
])
def test_a_store_failure_becomes_the_matching_http_error(tmp_path, error, status, detail):
    with pytest.raises(HTTPException) as raised:
        stream_meme(StreamFails(str(tmp_path / "media"), error), make_meme("a.png"))

    assert (raised.value.status_code, raised.value.detail) == (status, detail)


def test_a_stored_meme_is_streamed_with_its_type_and_length(store):
    meme = make_meme("a.png", size=5)
    store.put(meme.storage_key, b"12345")

    response = stream_meme(store, meme)

    assert response.media_type == "image/png" and response.headers["content-length"] == "5"
