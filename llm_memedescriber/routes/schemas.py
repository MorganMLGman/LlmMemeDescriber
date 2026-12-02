"""Request/response models used by the routers."""
from typing import Annotated, List, Optional

from pydantic import BaseModel, Field, StringConstraints, model_validator

# The id of a meme: the lowercase hex SHA-256 of its file.
MemeId = Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{64}$")]


class UpdateMemeRequest(BaseModel):
    """Request body for updating meme metadata."""
    category: Optional[str] = Field(None, max_length=100)
    keywords: Optional[str] = Field(None, max_length=500)
    description: Optional[str] = Field(None, max_length=2000)


class DuplicateInfo(BaseModel):
    """Information about a single duplicate."""
    id: str
    filename: str
    similarity: int  # hamming distance (0-64)
    preview_url: Optional[str] = None


class DuplicateGroup(BaseModel):
    """Group of duplicate memes."""
    primary: DuplicateInfo
    duplicates: List[DuplicateInfo]


class MergeDuplicatesRequest(BaseModel):
    """Request to merge duplicate memes."""
    primary_id: MemeId
    duplicate_ids: List[MemeId]
    merge_metadata: bool = True
    metadata_sources: Optional[List[MemeId]] = None


class BasicAuthLoginRequest(BaseModel):
    """Request body for Basic Auth login."""
    username: str
    password: str


class PairDTO(BaseModel):
    meme_a: MemeId
    meme_b: MemeId

    @model_validator(mode="after")
    def _two_different_memes(self):
        if self.meme_a == self.meme_b:
            raise ValueError("A pair needs two different memes")
        return self


class TokenGenerateRequest(BaseModel):
    """Request to generate a new API token."""
    name: str  # User-friendly name for the token
    expires_at: Optional[str] = None  # ISO format datetime string (optional)
