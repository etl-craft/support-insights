"""Prepare, share or remove what a compose run keeps outside its containers (S8.L).

    hosted.py check|create|share|drop < infra/compose/warehouse.<warehouse>.sql

A cloud warehouse, and an Engine DB on a managed PostgreSQL (``SI_ENGINE_HOSTED``), outlive the run.
``check`` refuses them when something is there that the run creates, so ``drop`` never removes what
the run did not make. ``share`` gives the reports the Engine DB's audit tables in the warehouse, the
platform's own way: Snowflake mirrors its Postgres, and Databricks registers its Lakebase in Unity
Catalog. The views in ``aud_mirror`` read them there, and are empty while the Engine DB is still in
the stack. It runs in the controller's image, which has the drivers.
"""

import csv
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request
from collections import defaultdict
from collections.abc import Callable
from datetime import UTC, datetime
from urllib.parse import unquote, urlsplit

import psycopg

sys.path.insert(0, "/checks/tests")
from pipeline_oracle import query_rows, warehouse_connection

WAREHOUSE = os.environ["SI_WAREHOUSE"]
CLOUD = WAREHOUSE in ("snowflake_iceberg", "databricks_iceberg")
HOSTED = bool(os.environ.get("SI_ENGINE_HOSTED"))
ENGINE = urlsplit(os.environ["ENGINE_JDBC_URL"].removeprefix("jdbc:"))
# The type each platform stores for one that columns.csv declares.
TYPES = {
    "snowflake_iceberg": {"TIMESTAMP(6) WITH TIME ZONE": "TIMESTAMP_LTZ(6)"},
    "databricks_iceberg": {"TIMESTAMP(6) WITH TIME ZONE": "TIMESTAMP", "VARCHAR": "STRING"},
}
# The mirror and its database on Snowflake, which never takes the name of a dropped one again.
MIRROR = "SUPPORT_INSIGHTS_AUDIT_"
# The Engine DB's name in Unity Catalog.
CATALOG = "etl_craft"


def engine_connection():
    return psycopg.connect(os.environ["ENGINE_JDBC_URL"].removeprefix("jdbc:"), user=os.environ["ENGINE_USER"],
                           password=os.environ["ENGINE_PASSWORD"], autocommit=True)


def audit_tables() -> dict[str, list[tuple[str, str]]]:
    """The audit tables the reports read, with their columns and types."""
    tables = defaultdict(list)
    with open("/checks/project/config/columns.csv", newline="") as stream:
        for row in csv.DictReader(stream):
            if row["SCHEMA_NAME"] == "aud_mirror":
                tables[row["TABLE_NAME"]].append((row["COLUMN_NAME"], row["DATA_TYPE"]))
    return tables


def view_sql(table: str, columns: list[tuple[str, str]], source: str | None) -> str:
    """A view with the declared columns and types over ``source``, or without rows."""
    values = ", ".join(f"CAST({name if source else 'NULL'} AS {TYPES[WAREHOUSE].get(kind, kind)}) AS {name}"
                       for name, kind in columns)
    return (f"CREATE OR REPLACE VIEW support_insights.aud_mirror.{table} AS SELECT {values} "
            + (f"FROM {source}" if source else "WHERE 1 = 0"))


def instance(connection) -> dict:
    """The Snowflake Postgres instance the Engine DB is on, when Snowflake can mirror it."""
    found = [row for row in query_rows(connection, "SHOW POSTGRES INSTANCES") if row["host"] == ENGINE.hostname]
    if not found:
        raise SystemExit(f"SI_ENGINE_URL: {ENGINE.hostname} is not a Postgres instance of the warehouse's Snowflake "
                         "account that this role sees; expected one that the role owns")
    if found[0]["compute_family"].startswith("BURST"):
        raise SystemExit(f"Postgres instance {found[0]['name']} is {found[0]['compute_family']}, which Snowflake does "
                         f"not mirror; first run ALTER POSTGRES INSTANCE {found[0]['name']} "
                         "SET COMPUTE_FAMILY = 'STANDARD_M' APPLY IMMEDIATELY")
    return found[0]


def mirrors(connection) -> list[str]:
    return [row["mirror_name"] for row in query_rows(connection, "CALL snowflake.postgres.list_mirrors()")
            if row["mirror_name"].upper().startswith(MIRROR)]


def mirror(connection) -> Callable[[str], str]:
    """Mirror the audit tables and return where each one's live view is."""
    source, name = instance(connection)["name"], f"{MIRROR}{datetime.now(UTC):%Y%m%d_%H%M%S}"
    tables = [f"etl_craft.{table}" for table in audit_tables()]
    execute = connection.cursor().execute
    execute(f"GRANT USAGE ON POSTGRES INSTANCE {source} TO APPLICATION snowflake")
    execute(f"CALL snowflake.postgres.create_mirror(mirror_name => '{name.lower()}', postgres_instance => '{source}', "
            f"postgres_database => '{ENGINE.path.strip('/')}', target_database => '{name}', "
            f"postgres_tables => {tables}, postgres_schemas => NULL)")
    for _ in range(60):
        states = {row["source_table_name"]: row["state"] for row in query_rows(
            connection, f"CALL snowflake.postgres.list_mirrored_tables('{name.lower()}')")}
        if len(states) == len(tables) and set(states.values()) == {"REPLICATING"}:
            return lambda table: f"{name}.etl_craft.{table}$live"
        time.sleep(15)
    raise SystemExit(f"mirror {name}: after 15 minutes its tables are {states}; expected all REPLICATING")


def databricks(method: str, path: str, body: dict | None = None) -> dict | None:
    """One call of the Lakebase API; None when the object does not exist."""
    url = urlsplit(os.environ["SI_WAREHOUSE_URL"])
    request = urllib.request.Request(
        f"https://{url.hostname}/api/2.0/postgres/{path}", method=method, data=json.dumps(body).encode() if body else None,
        headers={"Authorization": f"Bearer {unquote(url.password)}", "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            return json.load(response)
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return None
        raise SystemExit(f"{method} {path}: HTTP {error.code} {error.read().decode()[:400]}") from error


def branch() -> str:
    """The Lakebase branch the Engine DB is on."""
    for project in databricks("GET", "projects").get("projects", []):
        for found in databricks("GET", f"{project['name']}/branches").get("branches", []):
            if ENGINE.hostname in json.dumps(databricks("GET", f"{found['name']}/endpoints")):
                return found["name"]
    raise SystemExit(f"SI_ENGINE_URL: {ENGINE.hostname} is not a Lakebase endpoint of the warehouse's workspace")


def register(connection) -> Callable[[str], str]:
    """Register the Engine DB in Unity Catalog and return where each audit table is."""
    databricks("POST", f"catalogs?catalog_id={CATALOG}",
               {"spec": {"postgres_database": ENGINE.path.strip("/"), "branch": branch()}})
    for left in range(29, -1, -1):  # The tables appear a little after the catalog does.
        try:
            query_rows(connection, f"SELECT count(*) AS n FROM {CATALOG}.etl_craft.{next(iter(audit_tables()))}")
            break
        except Exception:
            if not left:
                raise
            time.sleep(10)
    return lambda table: f"{CATALOG}.etl_craft.{table}"


def leftovers(connection) -> list[str]:
    """What the warehouse still shares under a name this run uses."""
    if WAREHOUSE == "snowflake_iceberg":
        instance(connection)
        return [f"the mirror {name}" for name in mirrors(connection)]
    return [f"the catalog {CATALOG}"] if databricks("GET", f"catalogs/{CATALOG}") else []


def share(connection) -> None:
    source = (mirror if WAREHOUSE == "snowflake_iceberg" else register)(connection) if HOSTED else None
    for table, columns in audit_tables().items():
        connection.cursor().execute(view_sql(table, columns, source and source(table)))


def unshare(connection) -> None:
    if WAREHOUSE == "databricks_iceberg":
        databricks("DELETE", f"catalogs/{CATALOG}")
        return
    for name in mirrors(connection):
        connection.cursor().execute(f"CALL snowflake.postgres.drop_mirror('{name}')")


def main() -> int:
    command, script = sys.argv[1], sys.stdin.read()
    if CLOUD and (HOSTED or command == "share"):
        with warehouse_connection() as connection:
            if command == "share":
                share(connection)
                print("the warehouse shows the Engine DB's audit tables" if HOSTED else "the audit views are empty")
                return 0
            if command == "drop":
                unshare(connection)
            elif command == "check" and (found := leftovers(connection)):
                print(f"the warehouse already has {', '.join(found)}; expected nothing this run creates and later "
                      "drops. Drop it if an earlier run left it there", file=sys.stderr)
                return 1
    places = []
    if CLOUD:
        places.append(("the warehouse database support_insights", warehouse_connection, script))
    if HOSTED:
        places.append(("the Engine DB at SI_ENGINE_URL", engine_connection, "CREATE SCHEMA etl_craft;"))
    for place, connect, statements in places:
        schemas = re.findall(r"(?m)^CREATE SCHEMA (\w+);", statements)
        with connect() as connection:
            if command == "check":
                names = ", ".join(f"'{name}'" for name in schemas)
                found = query_rows(connection, "SELECT lower(schema_name) AS name FROM information_schema.schemata "
                                               f"WHERE lower(schema_name) IN ({names}) ORDER BY 1")
                if found:
                    print(f"{place} already has {', '.join(row['name'] for row in found)}; expected none of the "
                          "schemas this run creates and later drops. Drop them if an earlier run left them there, "
                          "or use another database", file=sys.stderr)
                    return 1
                continue
            work = [f"DROP SCHEMA IF EXISTS {name} CASCADE" for name in schemas] if command == "drop" \
                else [part for part in re.sub(r"--.*", "", statements).split(";") if part.strip()]
            for statement in work:
                connection.cursor().execute(statement)
        print(f"{place}: {command} {len(schemas)} schema(s)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
