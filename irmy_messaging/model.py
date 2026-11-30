import re
import time
from uuid import UUID
from typing import Annotated, Literal
from pydantic import BaseModel, Field, StringConstraints, AfterValidator, ValidationInfo


# An event older than this is dead-lettered by RabbitConsumer instead of handled. 24 hours, so a
# consumer that was down (a crash loop, a failed deploy, a database outage) still gets what queued
# up meanwhile; a consumer for which stale events are harmful passes a shorter limit.
_MAX_EVENT_AGE_SECONDS = 24 * 3600
DEFAULT_MAX_EVENT_AGE_SECONDS = _MAX_EVENT_AGE_SECONDS
_MAX_EVENT_FUTURE_SECONDS = 60

# Validation-context key overriding _MAX_EVENT_AGE_SECONDS for one validation,
# e.g. MessageHeaders.model_validate(headers, context={MAX_EVENT_AGE_CONTEXT_KEY: 3600}).
MAX_EVENT_AGE_CONTEXT_KEY = "max_event_age_seconds"


def _validate_timestamp(v: int, info: ValidationInfo) -> int:
    current_time = int(time.time())
    max_age = (info.context or {}).get(MAX_EVENT_AGE_CONTEXT_KEY) or _MAX_EVENT_AGE_SECONDS
    if current_time - v > max_age:
        raise ValueError(f"eventTimestamp is too old. Diff: {current_time - v}s")
    if v - current_time > _MAX_EVENT_FUTURE_SECONDS:
        raise ValueError("eventTimestamp is in the future.")
    return v


def _validate_signature_hex(v: str) -> str:
    if len(v) != 64 or not re.fullmatch(r"^[0-9a-fA-F]+$", v):
        raise ValueError("x-signature must be a valid SHA256 hexdigest")
    return v

_ProducerNameType = Annotated[
    str,
    StringConstraints(pattern=r"^[A-Za-z0-9_-]+$")
]

_TimestampType = Annotated[
    int,
    AfterValidator(_validate_timestamp)
]

_SignatureType = Annotated[
    str,
    AfterValidator(_validate_signature_hex)
]


class MessageHeaders(BaseModel):
    event_version: Literal[1] = Field(alias="eventVersion")
    event_timestamp: _TimestampType = Field(alias="eventTimestamp")
    tracing_id: UUID = Field(alias="tracingId")
    producer_name: _ProducerNameType = Field(alias="producerName")
    producer_id: UUID = Field(alias="producerId")
    x_signature: _SignatureType = Field(alias="x-signature")

    model_config = {
        "populate_by_name": True,
        "extra": "ignore"
    }
