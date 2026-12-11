
import os

import psycopg


DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://adpulse:local_dev_password@localhost:5432/adpulse"
)


def get_connection():
    """Create and return a PostgreSQL connection."""
    return psycopg.connect(DATABASE_URL)


def insert_event(event):
    """
    Insert an advertisement event into PostgreSQL.

    Returns:
        True  -> Event inserted successfully.
        False -> Event already exists.
    """

    query = """
        INSERT INTO ad_events (
            event_id,
            event_type,
            event_time,
            source,
            campaign_id,
            schema_version
        )
        VALUES (
            %(event_id)s,
            %(event_type)s,
            %(event_time)s,
            %(source)s,
            %(campaign_id)s,
            %(schema_version)s
        )
        ON CONFLICT (event_id) DO NOTHING
        RETURNING event_id;
    """

    with get_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(query, event)
            result = cursor.fetchone()

            return result is not None


def get_event(event_id):
    """Retrieve an event using its unique event ID."""

    query = """
        SELECT *
        FROM ad_events
        WHERE event_id = %s;
    """

    with get_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(query, (event_id,))
            return cursor.fetchone()


if __name__ == "__main__":

    sample_event = {
        "event_id": "evt_db_test_001",
        "event_type": "impression",
        "event_time": "2026-12-11T10:30:00+00:00",
        "source": "dsp_01",
        "campaign_id": "camp_101",
        "schema_version": 1
    }

    try:
        inserted = insert_event(sample_event)

        if inserted:
            print("Event inserted successfully!")
        else:
            print("Duplicate event detected. No new row inserted.")

        stored_event = get_event(sample_event["event_id"])

        print("\nRetrieved event:")
        print(stored_event)

    except Exception as error:
        print(f"Database operation failed: {error}")

