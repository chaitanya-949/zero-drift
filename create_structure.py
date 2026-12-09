from pathlib import Path

ROOT = Path(__file__).resolve().parent

# Directories to create
DIRECTORIES = [
    "config/schemas",
    "simulator",
    "ingestion",
    "processing",
    "storage",
    "storage/data/bronze",
    "storage/data/silver",
    "storage/data/gold",
    "recovery",
    "reconciliation",
    "monitoring",
    "dashboard",
    "tests",
    "docker",
    "docs",
]

# Files to create with starter content
FILES = {
    "config/__init__.py": "",
    "simulator/__init__.py": "",
    "ingestion/__init__.py": "",
    "processing/__init__.py": "",
    "storage/__init__.py": "",
    "recovery/__init__.py": "",
    "reconciliation/__init__.py": "",
    "monitoring/__init__.py": "",
    "dashboard/__init__.py": "",

    "config/schemas/ad_event_v1.json": """{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "AdEvent",
  "type": "object",
  "required": [
    "event_id",
    "event_type",
    "event_time",
    "source",
    "campaign_id"
  ],
  "properties": {
    "event_id": {"type": "string"},
    "event_type": {"type": "string"},
    "event_time": {"type": "string", "format": "date-time"},
    "source": {"type": "string"},
    "campaign_id": {"type": "string"},
    "schema_version": {"type": "integer"}
  }
}
""",

    "simulator/event_generator.py": '''"""Generate synthetic advertising events."""


def main():
    print("Ad event simulator - implementation pending")


if __name__ == "__main__":
    main()
''',

    "simulator/fault_injector.py": '''"""Inject duplicates, delays, schema drift and other failures."""


def main():
    print("Fault injector - implementation pending")


if __name__ == "__main__":
    main()
''',

    "simulator/ground_truth.py": '''"""Maintain the ground-truth ledger for generated events."""


class GroundTruthLedger:
    pass
''',

    "ingestion/producer.py": '''"""Publish advertising events to Kafka."""


def main():
    print("Kafka producer - implementation pending")


if __name__ == "__main__":
    main()
''',

    "ingestion/topics.py": '''"""Central Kafka topic names and configuration."""

RAW_EVENTS_TOPIC = "ad-events-raw"
VALID_EVENTS_TOPIC = "ad-events-valid"
DLQ_TOPIC = "ad-events-dlq"
''',

    "processing/consumer.py": '''"""Consume events from Kafka and coordinate processing."""


def main():
    print("Kafka consumer - implementation pending")


if __name__ == "__main__":
    main()
''',

    "processing/validator.py": '''"""Validate incoming events against versioned schemas."""


def validate_event(event: dict) -> bool:
    raise NotImplementedError
''',

    "processing/deduplicator.py": '''"""Detect duplicate events using event_id."""


def is_duplicate(event_id: str) -> bool:
    raise NotImplementedError
''',

    "processing/event_time.py": '''"""Handle event-time windows and late-arriving events."""


def process_event_time(event: dict):
    raise NotImplementedError
''',

    "storage/bronze_writer.py": '''"""Persist immutable raw events in the Bronze layer."""


def write_raw_event(event: dict):
    raise NotImplementedError
''',

    "storage/silver_repository.py": '''"""Persist validated and deduplicated events."""


def upsert_event(event: dict):
    raise NotImplementedError
''',

    "storage/gold_aggregator.py": '''"""Build campaign-level analytical aggregates."""


def aggregate_campaign_metrics():
    raise NotImplementedError
''',

    "recovery/replay_manager.py": '''"""Replay events from a selected time or offset range."""


def replay_events(start_time=None, end_time=None):
    raise NotImplementedError
''',

    "recovery/checkpoint_manager.py": '''"""Manage consumer progress and recovery checkpoints."""


def save_checkpoint():
    raise NotImplementedError
''',

    "reconciliation/reconcile.py": '''"""Compare generated, ingested, processed and billed events."""


def run_reconciliation():
    raise NotImplementedError
''',

    "monitoring/metrics.py": '''"""Expose pipeline health and processing metrics."""


def register_metrics():
    raise NotImplementedError
''',

    "dashboard/app.py": '''"""AdPulse monitoring dashboard."""


def main():
    print("Dashboard - implementation pending")


if __name__ == "__main__":
    main()
''',

    "tests/test_simulator.py": '''"""Tests for synthetic event generation."""


def test_placeholder():
    assert True
''',

    "tests/test_processing.py": '''"""Tests for event validation and processing."""


def test_placeholder():
    assert True
''',

    "tests/test_reconciliation.py": '''"""Tests for reconciliation logic."""


def test_placeholder():
    assert True
''',

    "docker/docker-compose.yml": """# Docker services will be configured in the infrastructure setup step.
services: {}
""",

    "requirements.txt": """# Dependencies will be added as we implement each component.
""",

    ".env.example": """# Application configuration
APP_ENV=development

# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_RAW_TOPIC=ad-events-raw
KAFKA_VALID_TOPIC=ad-events-valid
KAFKA_DLQ_TOPIC=ad-events-dlq

# PostgreSQL configuration
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DB=adpulse
POSTGRES_USER=adpulse
POSTGRES_PASSWORD=change_me
""",

    "docs/architecture.md": """# AdPulse Architecture

Architecture documentation will be added as the pipeline develops.

Planned flow:

Event Simulator -> Kafka -> Processing -> Storage -> Reconciliation
                                      -> Monitoring and Dashboard
""",

    "docs/demo-scenarios.md": """# Demo Scenarios

Planned reliability demonstrations:

1. Duplicate event detection
2. Late-arriving event correction
3. Schema change detection
4. Consumer crash and recovery
5. Event replay
6. End-to-end reconciliation
""",
}


def create_structure():
    print("\\nCreating AdPulse project structure...\\n")

    # Create directories
    for directory in DIRECTORIES:
        path = ROOT / directory
        path.mkdir(parents=True, exist_ok=True)
        print(f"[DIR]  {directory}")

        # Keep empty data directories visible in Git
        if directory.startswith("storage/data/"):
            (path / ".gitkeep").touch(exist_ok=True)

    # Create files without overwriting existing work
    created = 0
    skipped = 0

    for filename, content in FILES.items():
        path = ROOT / filename
        path.parent.mkdir(parents=True, exist_ok=True)

        if path.exists():
            print(f"[SKIP] {filename} (already exists)")
            skipped += 1
            continue

        path.write_text(content, encoding="utf-8")
        print(f"[FILE] {filename}")
        created += 1

    print("\\n-----------------------------------")
    print("Project structure created!")
    print(f"New files: {created}")
    print(f"Existing files preserved: {skipped}")
    print("-----------------------------------")


if __name__ == "__main__":
    create_structure()