from datetime import datetime, timezone
import re
from typing import Literal, Union, Optional
from pydantic import BaseModel, Field, field_validator

ORG_PATTERN = re.compile(r"^ORG-\d+$")
ROOM_PATTERN = re.compile(r"^[a-zA-Z0-9\-]{32,36}$")
USER_PATTERN = re.compile(r"^USR-ORG-\d+-\d+$")

class TelemetryEventModel(BaseModel):
    room_id: str = Field(..., min_length=32, max_length=36)
    org_id: str = Field(...)
    timestamp: datetime = Field(...)
    participant_count: Optional[int] = Field(None, ge=0)
    jitter_ms: Optional[float] = Field(None, ge=0.0)
    packet_loss_pct: Optional[float] = Field(None, ge=0.0, le=100.0)
    bitrate_kbps: Optional[int] = Field(None, ge=0)

    connection_state: Literal["stable", "degraded", "reconnecting"] = Field(...)

    @field_validator("org_id")
    @classmethod
    def validate_org_id(cls, v: str) -> str:
        if not ORG_PATTERN.match(v):
            raise ValueError("org_id must match format ORG-<number>")
        return v

    @field_validator("room_id")
    @classmethod
    def validate_room_id(cls, v: str) -> str:
        if not ROOM_PATTERN.match(v):
            raise ValueError("room_id must contain only alphanumeric characters and hyphens and be 32 to 36 characters long")
        return v

    @field_validator("timestamp", mode="before")
    @classmethod
    def parse_datetime(cls, v):
        if isinstance(v, str):
            if v.endswith("Z"):
                v = v[:-1] + "+00:00"
            try:
                dt = datetime.fromisoformat(v)
            except ValueError:
                raise ValueError(f"Invalid iso datetime format: {v}")
        elif isinstance(v, datetime):
            dt = v
        elif hasattr(v, "to_pydatetime"): # Handle pandas/numpy Timestamp
            dt = v.to_pydatetime()
        else:
            raise ValueError("timestamp must be a datetime object or ISO string")
        
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt

class SessionModel(BaseModel):
    room_id: str = Field(..., min_length=32, max_length=36)
    org_id: str = Field(...)
    started_at: datetime = Field(...)
    ended_at: datetime = Field(...)
    duration_minutes: float = Field(..., ge=0.0)
    host_user_id: str = Field(...)
    max_participants: int = Field(..., ge=0)
    plan_type: Literal["enterprise", "growth", "business", "starter"] = Field(...)
    country: Literal["BR", "CO", "MX", "PE", "AR", "CL"] = Field(...)

    @field_validator("org_id")
    @classmethod
    def validate_org_id(cls, v: str) -> str:
        if not ORG_PATTERN.match(v):
            raise ValueError("org_id must match format ORG-<number>")
        return v

    @field_validator("room_id")
    @classmethod
    def validate_room_id(cls, v: str) -> str:
        if not ROOM_PATTERN.match(v):
            raise ValueError("room_id must contain only alphanumeric characters and hyphens and be 32 to 36 characters long")
        return v

    @field_validator("host_user_id")
    @classmethod
    def validate_host_user_id(cls, v: str) -> str:
        if not USER_PATTERN.match(v):
            raise ValueError("host_user_id must match format USR-ORG-<org_num>-<user_num>")
        return v

    @field_validator("started_at", "ended_at", mode="before")
    @classmethod
    def parse_datetime(cls, v):
        if isinstance(v, str):
            if v.endswith("Z"):
                v = v[:-1] + "+00:00"
            try:
                dt = datetime.fromisoformat(v)
            except ValueError:
                raise ValueError(f"Invalid iso datetime format: {v}")
        elif isinstance(v, datetime):
            dt = v
        elif hasattr(v, "to_pydatetime"): # Handle pandas/numpy Timestamp
            dt = v.to_pydatetime()
        else:
            raise ValueError("datetime must be a datetime object or ISO string")
        
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
