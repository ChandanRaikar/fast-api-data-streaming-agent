from datetime import datetime, timezone
from math import isfinite
from typing import Literal
from uuid import UUID, uuid4
from pydantic import BaseModel, ConfigDict, Field, field_validator


def now() -> datetime:
    return datetime.now(timezone.utc)


class Event(BaseModel):
    model_config = ConfigDict(extra="forbid")
    event_id: UUID = Field(default_factory=uuid4)
    source: str = Field(min_length=1, max_length=80, pattern=r"^[a-zA-Z0-9_.-]+$")
    metric: str = Field(min_length=1, max_length=80, pattern=r"^[a-zA-Z0-9_.-]+$")
    timestamp: datetime = Field(default_factory=now)
    value: float = Field(ge=-1e12, le=1e12)
    tags: dict[str, str] = Field(default_factory=dict, max_length=20)

    @field_validator("value")
    @classmethod
    def validate_value(cls, value):
        if not isfinite(value):
            raise ValueError("value must be finite")
        return value

    @field_validator("timestamp")
    @classmethod
    def validate_timestamp(cls, value):
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("timestamp must include timezone")
        return value.astimezone(timezone.utc)

    @field_validator("tags")
    @classmethod
    def validate_tags(cls, value):
        if any(len(k) > 80 or len(v) > 256 for k, v in value.items()):
            raise ValueError("tag keys or values too long")
        return value

    @property
    def partition_key(self):
        return f"{self.source}:{self.metric}"


class Decision(BaseModel):
    event: Event
    status: Literal["warming_up", "normal", "anomaly"]
    z_score: float | None
    baseline_mean: float | None
    baseline_std: float | None
    baseline_samples: int
    severity: Literal["info", "warning", "critical"]
    processed_at: datetime = Field(default_factory=now)


class Insight(BaseModel):
    event_id: UUID
    source: str
    metric: str
    severity: Literal["warning", "critical"]
    summary: str
    recommendation: str
    method: Literal["rule_based", "llm"]
    analyzed_at: datetime = Field(default_factory=now)
