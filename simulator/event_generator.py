"""Generate synthetic advertising events."""



import random
import uuid
from datetime import datetime, timezone


CAMPAIGN_IDS = [
    "camp_101",
    "camp_102",
    "camp_103",
    "camp_104"
]

SOURCES = [
    "dsp_01",
    "dsp_02",
    "dsp_03"
]

EVENT_TYPES = [
    "impression",
    "click",
    "conversion"
]


def generate_event():
    """Generate one simulated advertisement event."""

    event = {
        "event_id": f"evt_{uuid.uuid4().hex[:12]}",
        "event_type": random.choices(
            EVENT_TYPES,
            weights=[70, 25, 5],
            k=1
        )[0],
        "event_time": datetime.now(timezone.utc).isoformat(),
        "source": random.choice(SOURCES),
        "campaign_id": random.choice(CAMPAIGN_IDS),
        "schema_version": 1
    }

    return event


if __name__ == "__main__":
    for _ in range(5):
        print(generate_event())
