"""Expected business rows computed only from generator records and seed files."""

import csv
import math
import os
from datetime import datetime
from pathlib import Path
from urllib.parse import parse_qsl, unquote, urlsplit

SEEDS = Path(__file__).parents[1] / "project/seeds/support_insights/ds"


def lookup(table, source, key, source_id):
    with (SEEDS / table / "data.csv").open() as stream:
        return {
            r[source]: int(r[key])
            for r in csv.DictReader(stream, delimiter="|")
            if int(r["source_id"]) == source_id
        }


def seconds(value):
    hours, minutes, seconds = (int(x) for x in value.split(":"))
    return hours * 3600 + minutes * 60 + seconds


def expected(client, data):
    """Port the source's business meanings independently of all project SQL and scripts."""
    a, b = client == "alpha", client == "beta"
    source_id = {"alpha": 1, "beta": 2, "gamma": 3}[client]
    fields = {
        "alpha": (
            "INTERACTION_ID",
            "AGENT_PSEUDO_NAME",
            "SUPPORT_CATEGORY",
            "TYPE_OF_CUSTOMER",
            "CONTACT_DATE",
            "%d/%m/%Y %H:%M:%S",
        ),
        "beta": (
            "SUPPORT_IDENTIFIER",
            "AGENT_CODE",
            "CONTACT_REGARDING",
            "CUSTOMER_TYPE",
            "DATE_OF_INTERACTION",
            "%Y%m%d%H%M%S",
        ),
        "gamma": (
            "TICKET_IDENTIFIER",
            "AGENT_NAME",
            "SUPPORT_CATEGORY",
            "TYPE_OF_CUSTOMER",
            "DATE_OF_CALL",
            "%m%d%Y%H%M%S",
        ),
    }[client]
    identity, agent, area, customer, day, date_format = fields
    status = data[
        "INTERACTION_STATUS" if a else "STATUS_OF_INTERACTION" if b else "CALL_STATUS"
    ]
    if b:
        status = {
            "INTERACTION COMPLETED": "COMPLETED",
            "CUSTOMER DROPPED": "DROPPED",
        }.get(status, status)
    handle = (
        int(data["INTERACTION_DURATION" if a else "DURATION"])
        if not b
        else seconds(data["CONTACT_DURATION"])
    )
    work = (
        int(data["TOTAL_TIME"]) - handle
        if a
        else seconds(data["AFTER_CONTACT_WORK_TIME"])
        if b
        else int(data["WORK_TIME"])
    )
    rating = (
        math.ceil(int(data["RATING"]) / 2)
        if a
        else int(data["SUPPORT_RATING"])
        if b
        else ["WORST", "BAD", "NEUTRAL", "GOOD", "BEST"].index(data["RATING"]) + 1
    )
    return {
        "source_id": {"alpha": 1, "beta": 2, "gamma": 3}[client],
        "source_system_identifier": f"CLIENT_{client.upper()}-{data[identity]}",
        "agent_id": lookup("agents", "pseudo_code", "agent_id", source_id).get(
            data[agent]
        ),
        "interaction_date": datetime.strptime(data[day], date_format).isoformat(
            sep=" "
        ),
        "support_area_id": lookup(
            "support_areas", "support_area_name", "support_area_id", source_id
        ).get(data[area]),
        "customer_type_id": lookup(
            "customer_types", "customer_type_name", "customer_type_id", source_id
        ).get(data[customer]),
        "interaction_status": status,
        "interaction_type": data[
            "INTERACTION_TYPE" if a else "TYPE_OF_INTERACTION" if b else "CALL_TYPE"
        ],
        "handle_time": handle,
        "work_time": work,
        "first_contact_resolution": data[
            "RESOLVED_IN_FIRST_CONTACT" if not b else "FIRST_CONTACT_SOLVE"
        ]
        == ("YES" if a else "TRUE" if b else "1"),
        "query_status": data[
            "STATUS_OF_CUSTOMER_INCIDENT"
            if a
            else "INCIDENT_STATUS"
            if b
            else "TICKET_STATUS"
        ],
        "solution_type": data[
            "SOLUTION_TYPE"
            if a
            else "TYPE_OF_RESOLUTION"
            if b
            else "RESOLUTION_CATEGORY"
        ],
        "customer_rating": rating,
    }


def eligible(row):
    """Incomplete values remain eligible; only the declared rejection policies exclude a row."""
    return (
        bool(row["source_system_identifier"].strip())
        and all(
            row[key] is None or row[key] >= 0 for key in ("handle_time", "work_time")
        )
        and (row["customer_rating"] is None or 1 <= row["customer_rating"] <= 5)
    )


def warehouse_connection():
    """Connect to the demo's warehouse, per ``SI_WAREHOUSE`` (default Trino, through a port-forward).

    The compose stack's PostgreSQL and the cloud warehouses are ``SI_WAREHOUSE_URL``; the DuckDB
    file is opened read-only, waiting while an etl-craft task holds its single writer lock.
    """
    kind = os.environ.get("SI_WAREHOUSE", "trino_iceberg")
    if kind == "postgres":
        import psycopg

        return psycopg.connect(os.environ["SI_WAREHOUSE_URL"], options="-c search_path=ods")
    if kind == "duckdb":
        import time

        import duckdb

        deadline = time.monotonic() + 300
        while True:
            try:
                connection = duckdb.connect(os.environ["SI_WAREHOUSE_FILE"], read_only=True)
                break
            except duckdb.IOException as error:
                if "lock" not in str(error).lower() or time.monotonic() > deadline:
                    raise
                time.sleep(1)
        connection.execute("USE support_insights.ods")
        return connection
    if kind != "trino_iceberg":
        return cloud_connection(kind)
    from trino.dbapi import connect

    return connect(
        host=os.environ.get("SI_TRINO_HOST", "localhost"),
        port=int(os.environ.get("SI_TRINO_PORT", "8080")),
        user="etl_craft",
        catalog="support_insights",
        schema="ods",
    )


def cloud_connection(kind):
    """Connect to Snowflake or Databricks at ``SI_WAREHOUSE_URL`` with its token, in UTC."""
    url = urlsplit(os.environ["SI_WAREHOUSE_URL"])
    settings = dict(parse_qsl(url.query))
    if kind == "snowflake_iceberg":
        import snowflake.connector

        return snowflake.connector.connect(
            account=url.hostname,
            user=unquote(url.username),
            token=unquote(url.password),
            authenticator="PROGRAMMATIC_ACCESS_TOKEN",
            database="support_insights",
            warehouse=settings["warehouse"],
            role=settings["role"],
            session_parameters={"TIMEZONE": "UTC"},
            paramstyle="qmark",
        )
    from databricks import sql

    return sql.connect(
        server_hostname=url.hostname,
        http_path=settings["http_path"],
        access_token=unquote(url.password),
        catalog="support_insights",
        session_configuration={"timezone": "UTC"},
    )


def query_rows(connection, sql, parameters=None):
    if type(connection).__module__.startswith("psycopg"):
        sql = sql.replace("?", "%s")
    cursor = connection.cursor()
    cursor.execute(sql, parameters)
    # DuckDB names a column as its table declares it, so in upper case for the audit mirror.
    columns = [column[0].lower() for column in cursor.description]
    return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]


def stage_validity(connection, run_id):
    """Capture staged business keys and their rule outcomes before the next replacement."""
    stage = query_rows(
        connection,
        """
        SELECT source_id, source_system_identifier, CAST(row_id AS VARCHAR(40)) AS row_key
        FROM pre_ods.customer_support_stage WHERE pipeline_run_id = ?
    """,
        [run_id],
    )
    keys = {(row["source_id"], row["source_system_identifier"]) for row in stage}
    if len(keys) != len(stage):
        raise AssertionError(f"PRE_ODS run {run_id} duplicates business keys")
    flags = query_rows(
        connection,
        """
        SELECT r.business_rule_key, r.status
        FROM aud_mirror.aud_business_rules_results r
        WHERE r.target_catalog_name = 'support_insights' AND r.target_schema_name = 'pre_ods'
          AND r.target_table_name = 'customer_support_stage'
          AND EXISTS (
            SELECT 1 FROM aud_mirror.aud_business_rules_run_log b
            JOIN aud_mirror.aud_task_run_log t ON t.task_run_id = b.task_run_id
            WHERE b.business_rule_run_id = r.business_rule_run_id AND t.pipeline_run_id = ?
          )
    """,
        [run_id],
    )
    staged = {row["row_key"] for row in stage}
    rejected = {
        row["business_rule_key"] for row in flags if row["status"] == "REJECT"
    } & staged
    incomplete = {
        row["business_rule_key"] for row in flags if row["status"] == "INCOMPLETE"
    } & staged
    return {
        "run_id": run_id,
        "staged": len(stage),
        "rejected": len(rejected),
        "incomplete_only": len(incomplete - rejected),
    }
