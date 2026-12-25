"""Authenticated MinIO signal delivery; retries use durable event receipts."""

import logging
import asyncio
import hmac
import json
import os
import sqlite3
import tempfile
import uuid
from datetime import datetime
from pathlib import Path
from urllib.parse import unquote_plus

import trino
from aiohttp import web

LOGGER = logging.getLogger(__name__)


COLUMNS = ("event_key", "object_key", "etag", "size", "event_time")


class Landing:
    """Lands signal rows in the warehouse's lnd.gamma_object_events, per ``SI_WAREHOUSE``.

    Trino and PostgreSQL take an INSERT from this read-free account. A DuckDB file has one
    writer, etl-craft; there each signal is a JSON file in ``GAMMA_EVENTS_DIR``, which the
    DuckDB view lnd.gamma_object_events reads.
    """

    def __init__(self):
        self.kind = os.environ.get("SI_WAREHOUSE", "trino_iceberg")
        if self.kind == "trino_iceberg":
            self.connection = trino.dbapi.connect(
                host="trino", port=8080, user="gamma_signal", catalog="warehouse", schema="lnd",
            )
        elif self.kind == "postgres":
            import psycopg

            self.connection = psycopg.connect(os.environ["SI_WAREHOUSE_URL"], autocommit=True)
        elif self.kind == "duckdb":
            self.connection = None
            self.folder = Path(os.environ["GAMMA_EVENTS_DIR"])
        else:
            raise ValueError(f"SI_WAREHOUSE={self.kind!r}; expected trino_iceberg, postgres or duckdb")

    def add(self, row):
        """Land one signal row (``COLUMNS``); return once the warehouse holds it."""
        if self.kind == "duckdb":
            with tempfile.NamedTemporaryFile("w", dir=self.folder, suffix=".tmp", delete=False) as out:
                json.dump(dict(zip(COLUMNS, row, strict=True)), out, default=str)
            os.replace(out.name, self.folder / f"{uuid.uuid4().hex}.json")
            return
        placeholders = ", ".join(["?" if self.kind == "trino_iceberg" else "%s"] * len(COLUMNS))
        cursor = self.connection.cursor()
        cursor.execute(
            f"INSERT INTO {'' if self.kind == 'trino_iceberg' else 'lnd.'}gamma_object_events "
            f"({', '.join(COLUMNS)}) VALUES ({placeholders})",
            list(row),
        )
        if self.kind == "trino_iceberg":
            cursor.fetchall()

    def close(self):
        if self.connection is not None:
            self.connection.close()


def deliver(records):
    with sqlite3.connect(os.environ["SQLITE_DB_FILE"], timeout=30) as db:
        db.execute(
            "CREATE TABLE IF NOT EXISTS event_receipts(object_key TEXT, etag TEXT, PRIMARY KEY(object_key,etag))"
        )
        db.execute("BEGIN IMMEDIATE")
        landing = Landing()
        try:
            for record in records:
                if not record["eventName"].startswith("s3:ObjectCreated:"):
                    continue
                obj = record["s3"]["object"]
                key = unquote_plus(obj["key"])
                bucket = record["s3"]["bucket"]["name"]
                if bucket != "gamma" or not key.endswith(".csv.gz"):
                    raise web.HTTPBadRequest(
                        text=f"Gamma event bucket={bucket!r}, object_key={key!r}; "
                        "expected gamma bucket and .csv.gz suffix; fix notification filter"
                    )
                etag = obj["eTag"]
                if not isinstance(etag, str) or not etag:
                    raise web.HTTPBadRequest(
                        text=f"Gamma object {key!r}: eTag={etag!r}; "
                        "expected a nonempty ETag string; fix notification payload"
                    )
                size = obj["size"]
                when = datetime.fromisoformat(
                    record["eventTime"].replace("Z", "+00:00")
                )
                if (
                    not isinstance(size, int)
                    or isinstance(size, bool)
                    or size < 0
                    or when.tzinfo is None
                ):
                    raise web.HTTPBadRequest(
                        text=f"Gamma object {key!r}: size={size!r}, "
                        f"eventTime={record['eventTime']!r}; expected nonnegative integer "
                        "size and zoned eventTime; fix notification payload"
                    )
                if db.execute(
                    "SELECT 1 FROM event_receipts WHERE object_key=? AND etag=?",
                    (key, etag),
                ).fetchone():
                    continue
                # The receipt is committed only after the warehouse holds the signal.
                landing.add([json.dumps([key, etag], separators=(",", ":")), key, etag, size, when])
                db.execute("INSERT INTO event_receipts VALUES (?, ?)", (key, etag))
            db.commit()
        finally:
            landing.close()


async def receive(request):
    if not hmac.compare_digest(
        request.headers.get("Authorization", ""),
        "Bearer " + os.environ["GAMMA_WEBHOOK_TOKEN"],
    ):
        raise web.HTTPUnauthorized(
            text="Expected configured MinIO webhook bearer token"
        )
    try:
        payload = await request.json()
        records = payload["Records"]
        await asyncio.to_thread(deliver, records)
    except (KeyError, TypeError, ValueError) as exc:
        LOGGER.warning("invalid MinIO event (%s): %r", type(exc).__name__, exc)
        raise web.HTTPBadRequest(
            text="Invalid MinIO event; expected Records with key, eTag, size and eventTime; "
            "fix notification payload"
        ) from exc
    return web.json_response({"accepted": len(records)})
