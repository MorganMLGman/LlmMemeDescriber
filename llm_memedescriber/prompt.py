"""The Gemini prompt: a copy saved in the database wins over the one shipped with the image."""
import datetime
import logging
from pathlib import Path
from typing import Tuple

from sqlalchemy.exc import SQLAlchemyError

from .db_helpers import session_scope
from .models import AppSetting

logger = logging.getLogger(__name__)

DEFAULT_PROMPT_PATH = Path(__file__).resolve().parent.parent / "PROMPT.txt"
PROMPT_KEY = "prompt"


def load_prompt(engine) -> Tuple[str, str]:
    """Return (text, source) where source is 'custom' or 'default'.

    Read on every call so a prompt saved through the API takes effect on the next generation.
    A missing or blank saved prompt, or a database that cannot be read, falls back to the default.
    """
    try:
        with session_scope(engine) as session:
            saved = session.get(AppSetting, PROMPT_KEY)
            if saved is not None and saved.value.strip():
                return saved.value, "custom"
    except SQLAlchemyError as exc:
        logger.warning("Failed to read the saved prompt: %s", exc)
    return DEFAULT_PROMPT_PATH.read_text(encoding="utf-8"), "default"


def save_custom_prompt(engine, text: str) -> None:
    with session_scope(engine) as session:
        setting = session.get(AppSetting, PROMPT_KEY) or AppSetting(key=PROMPT_KEY, value=text)
        setting.value = text
        setting.updated_at = datetime.datetime.now(datetime.timezone.utc)
        session.add(setting)
        session.commit()
