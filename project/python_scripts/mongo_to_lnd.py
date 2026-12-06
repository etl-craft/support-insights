"""Stream Alpha's monotonic deliveries into the declared landing batch."""

import os

from etl_craft.scripting import Offset, ScriptResult
from pymongo import MongoClient
from source_rows import raw

# Documents read per run. The generator writes about 5,500 an hour and Alpha runs every
# 15 minutes, so 5,000 a run drains a backlog instead of letting it grow; 1,000 could not.
BATCH = 5000


def run(task):
    start = int(task.offset.value) if task.offset else 0
    last = start
    task.logger.info(
        "reading support documents after serial number %d from mongodb:27017", start
    )
    with MongoClient(
        host="mongodb",
        port=27017,
        username=os.environ["MONGO_USER"],
        password=os.environ["MONGO_PASSWORD"],
        authSource="admin",
        serverSelectionTimeoutMS=30000,
        tz_aware=True,
    ) as client:
        collection = client["support_insights"]["support"]
        cursor = (
            collection.find({"serial_number": {"$gt": start}})
            .sort("serial_number", 1)
            .limit(BATCH)
            .batch_size(1)
        )

        def rows():
            nonlocal last
            for document in cursor:
                last = document["serial_number"]
                row = raw("alpha", document)
                yield row | {
                    "source_timestamp": document["created_at"],
                    "serial_number": last,
                }

        count = task.replace_landing(rows())
    if count:
        task.logger.info("landed %d document(s); last serial number %d", count, last)
    else:
        task.logger.info("no new documents after serial number %d", start)
    return ScriptResult(count, Offset.number(last))
