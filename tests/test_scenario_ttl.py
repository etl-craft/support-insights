"""Scenario documents must outlive the Alpha collection's two-day TTL on created_at."""

import logging
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "generators"))

# The generator opens a log file under /app/logs at import; tests keep it in memory.
with mock.patch("logging.FileHandler", lambda *args, **kwargs: logging.NullHandler()):
    import client_alpha_data_generator as alpha  # noqa: E402
import scenarios  # noqa: E402

TTL = timedelta(seconds=172800)


class Collection:
    def __init__(self):
        self.documents = []

    def bulk_write(self, operations, ordered):
        self.documents += [op._doc["$set"] for op in operations]


def test_scenario_documents_are_stamped_inside_the_ttl():
    db = sqlite3.connect(":memory:")
    db.execute(
        "CREATE TABLE checkpoints(script_name TEXT PRIMARY KEY, script_status TEXT, processing_count INTEGER,"
        " new_records INTEGER, update_records INTEGER, null_records INTEGER, max_serial_number INTEGER,"
        " max_record_id INTEGER, change_timestamp TEXT)"
    )
    rows = scenarios.catalog("alpha")["replay"][0]
    source = Collection()
    alpha.generate_and_update_records(
        [], [], [], 100, 100, len(rows), source, 100, db, "alpha", scenario_rows=rows
    )
    (document,) = source.documents
    assert document["INTERACTION_ID"] == 90022
    assert datetime.now(timezone.utc) - document["created_at"] < TTL
