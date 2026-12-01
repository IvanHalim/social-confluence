from dataclasses import dataclass, asdict
from datetime import datetime, timezone
import hashlib
import json
import re
from typing import Literal
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


def canonical_json(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def digest(value):
    return hashlib.sha256(canonical_json(value).encode()).hexdigest()


def utc_iso(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Timestamp requires an explicit UTC offset")
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def now_utc():
    return utc_iso(datetime.now(timezone.utc))


@dataclass(frozen=True)
class SourceSpec:
    platform: str
    target: str
    page_size: int = 50

    def __post_init__(self):
        if self.platform not in ("reddit", "bluesky"):
            raise ValueError("Supported sources: reddit and bluesky")
        pattern = r"[A-Za-z0-9_]{2,32}" if self.platform == "reddit" else r"[A-Za-z0-9.:-]{3,200}"
        if not re.fullmatch(pattern, self.target):
            raise ValueError("Invalid subreddit, Bluesky handle or DID")
        if type(self.page_size) is not int or not 1 <= self.page_size <= 100:
            raise ValueError("page_size must be an integer from 1 to 100")

    @property
    def source_id(self):
        return self.platform + ":" + digest(asdict(self))[:20]


@dataclass(frozen=True)
class Page:
    source: SourceSpec
    cursor: str | None
    next_cursor: str | None
    observed_at: str
    payload: dict

    def __post_init__(self):
        if utc_iso(self.observed_at) != self.observed_at:
            raise ValueError("Page observed_at must use normalized UTC precision")
        for cursor in (self.cursor, self.next_cursor):
            if cursor is not None and (not isinstance(cursor, str) or not cursor or len(cursor) > 2000):
                raise ValueError("Cursor must be a nonempty string or null")
        if self.next_cursor is not None and self.next_cursor == self.cursor:
            raise ValueError("Source returned the same cursor; refusing a pagination loop")

    def to_dict(self):
        return {"format_version": 1, **asdict(self)}

    @property
    def page_id(self):
        return digest(self.to_dict())

    @classmethod
    def from_dict(cls, value):
        if value.get("format_version") != 1:
            raise ValueError("Unsupported archive format")
        return cls(SourceSpec(**value["source"]), value["cursor"], value["next_cursor"],
                   value["observed_at"], value["payload"])


class CanonicalPost(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)
    schema_version: int = 1
    platform: Literal["reddit", "bluesky"]
    post_id: str = Field(min_length=1, max_length=500)
    author_id: str | None = Field(default=None, max_length=500)
    created_at: str
    observed_at: str
    text: str = Field(max_length=100000)
    permalink: str
    links: tuple[str, ...] = ()
    score: int | None = None
    likes: int | None = Field(default=None, ge=0)
    replies: int | None = Field(default=None, ge=0)
    reposts: int | None = Field(default=None, ge=0)
    is_deleted: bool = False
    quality_flags: tuple[str, ...] = ()

    @field_validator("created_at", "observed_at")
    @classmethod
    def timestamps(cls, value):
        return utc_iso(value)

    @field_validator("post_id", "author_id")
    @classmethod
    def identifiers(cls, value):
        if value is not None and (not value.strip() or any(ord(c) < 32 for c in value)):
            raise ValueError("Invalid identifier")
        return value

    @field_validator("text", "links")
    @classmethod
    def storage_strings(cls, value):
        # PostgreSQL text cannot store NUL; reject before any row mutation so
        # both backends can quarantine the row and continue the page.
        strings = (value,) if isinstance(value, str) else value
        if any("\x00" in text for text in strings):
            raise ValueError("Text and links must not contain NUL characters")
        return value

    @model_validator(mode="after")
    def deleted_content(self):
        if self.is_deleted and (self.text or self.links or self.author_id):
            raise ValueError("A tombstone must not expose content or an author")
        return self

    @property
    def post_key(self):
        return self.platform + ":" + self.post_id

    @property
    def author_key(self):
        return self.platform + ":" + self.author_id if self.author_id else None

    @property
    def content_hash(self):
        return digest(self.model_dump(exclude={"observed_at"}))
