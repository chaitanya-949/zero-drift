"""Validate incoming events against versioned schemas."""


from typing import Literal

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    ValidationError
)


class AdEvent(BaseModel):
    """Schema definition for AdPulse advertisement events."""

    model_config = ConfigDict(extra="forbid")

    event_id: str = Field(min_length=1)
    event_type: Literal["impression", "click", "conversion"]
    event_time: AwareDatetime
    source: str = Field(min_length=1)
    campaign_id: str = Field(min_length=1)
    schema_version: Literal[1]


def validate_event(event: dict) -> dict:
    """
    Validate an incoming advertisement event.

    Returns a validated dictionary.
    Raises ValidationError if the event is invalid.
    """

    validated_event = AdEvent.model_validate(event)

    return validated_event.model_dump()


if __name__ == "__main__":

    valid_event = {
        "event_id": "evt_validation_001",
        "event_type": "impression",
        "event_time": "2026-12-11T10:30:00+00:00",
        "source": "dsp_01",
        "campaign_id": "camp_101",
        "schema_version": 1
    }

    print("Testing valid event...")

    try:
        result = validate_event(valid_event)
        print("VALID EVENT")
        print(result)

    except ValidationError as error:
        print("INVALID EVENT")
        print(error)

    print("\nTesting invalid event...")

    invalid_event = {
        "event_id": "evt_invalid_001",
        "event_type": "purchase",
        "event_time": "2026-12-11T10:30:00+00:00",
        "source": "dsp_01",
        "campaign_id": "camp_101",
        "schema_version": 1
    }

    try:
        result = validate_event(invalid_event)
        print("VALID EVENT")
        print(result)

    except ValidationError as error:
        print("INVALID EVENT")
        print(error)

