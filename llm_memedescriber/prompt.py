"""The Gemini prompt: an operator-edited copy in /data wins over the one shipped with the image."""
import logging
import os
import tempfile
from pathlib import Path
from typing import Tuple

from .constants import CUSTOM_PROMPT_PATH

logger = logging.getLogger(__name__)

DEFAULT_PROMPT_PATH = Path(__file__).resolve().parent.parent / "PROMPT.txt"


def load_prompt() -> Tuple[str, str]:
    """Return (text, source) where source is 'custom' or 'default'.

    Read on every call so a prompt saved through the API takes effect on the next generation.
    A missing, unreadable, undecodable or blank custom file falls back to the default.
    """
    try:
        custom = Path(CUSTOM_PROMPT_PATH).read_text(encoding="utf-8")
        if custom.strip():
            return custom, "custom"
    except FileNotFoundError:
        pass
    except (OSError, ValueError) as exc:  # ValueError covers UnicodeDecodeError
        logger.warning("Failed to read custom prompt: %s", exc)
    return DEFAULT_PROMPT_PATH.read_text(encoding="utf-8"), "default"


def save_custom_prompt(text: str) -> None:
    """Write the custom prompt atomically so a concurrent load_prompt() never sees a half-written file."""
    path = Path(CUSTOM_PROMPT_PATH)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=".prompt-", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as tmp:
            tmp.write(text)
        os.replace(tmp_name, path)
    except BaseException:
        os.unlink(tmp_name)
        raise
