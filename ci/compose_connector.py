"""Write the connector and connection variables of a one-shot compose run (S8.L).

    compose_connector.py WAREHOUSE OUT_DIR

The connector comes from project/craft-connector.yml: every orchestration, retention, cloning and
docs setting stays as the team wrote it. Only what is the deployment's changes: the PROD profile
alone is kept, the object store and mail hosts point at infra/compose's services, and the Engine DB
and warehouse sections name this run's. Cloning is off on a cloud platform, which shares the Engine
DB's audit tables itself (ci/hosted.py). OUT_DIR gets craft-connector.yml, bootstrap.yml (the same
without Orchestration.Project, for the admin's bootstrap before the project exists), and, appended
to ``env``, the addresses and passwords that infra/compose/compose.yml reads.

A cloud warehouse is ``SI_WAREHOUSE_URL``; ``SI_ENGINE_URL``, when set, is a PostgreSQL server
elsewhere for the Engine DB. Without it the Engine DB is infra/compose's own.
"""

import os
import secrets
import sys
from pathlib import Path
from urllib.parse import parse_qsl, unquote, urlsplit

import yaml

ROOT = Path(__file__).parents[1]
PROFILES = ("dev", "sit", "uat")
URLS = {
    "snowflake_iceberg": "snowflake://USER:TOKEN@ACCOUNT/support_insights?warehouse=NAME&role=NAME",
    "databricks_iceberg": "databricks://token:TOKEN@HOST/support_insights?http_path=/sql/1.0/warehouses/ID",
}
WAREHOUSES = ("postgres", "duckdb", *URLS)


def cloud(warehouse: str) -> tuple[dict, str]:
    """The Warehouse section for ``SI_WAREHOUSE_URL``, and its token."""
    url = urlsplit(os.environ.get("SI_WAREHOUSE_URL", ""))
    settings = dict(parse_qsl(url.query))
    expected = dict(parse_qsl(urlsplit(URLS[warehouse]).query))
    if (url.scheme, url.path) != (warehouse.split("_")[0], "/support_insights") or not (
        url.hostname and url.username and url.password and settings.keys() == expected.keys()
    ):
        raise SystemExit(f"SI_WAREHOUSE_URL is not a {warehouse} address; expected {URLS[warehouse]}")
    profile = {"Schema": "aud_mirror", "Token": "WAREHOUSE_SECRET"}
    if warehouse == "snowflake_iceberg":
        profile |= {"User": unquote(url.username), "Account": url.hostname, "Database": "support_insights",
                    "Warehouse": settings["warehouse"], "Role": settings["role"]}
    else:
        profile |= {"Jdbc_url": f"jdbc:databricks://{url.hostname}:443;httpPath={settings['http_path']}",
                    "Catalog": "support_insights"}
    name = {"snowflake_iceberg": "Snowflake", "databricks_iceberg": "Databricks"}[warehouse]
    return {"Name": name, "Table_format": "ICEBERG", "prod": profile}, unquote(url.password)


def warehouse_section(warehouse: str) -> tuple[dict, dict[str, str]]:
    """The connector's Warehouse section and the variables compose.yml reads for it."""
    if warehouse in URLS:
        section, token = cloud(warehouse)
        return section, {"WAREHOUSE_PASSWORD": token, "SI_WAREHOUSE_URL": os.environ["SI_WAREHOUSE_URL"]}
    password = secrets.token_hex(24)
    variables = {"WAREHOUSE_PASSWORD": password}
    if warehouse == "duckdb":
        profile = {"Jdbc_url": "jdbc:duckdb:/warehouse/support_insights.duckdb", "Schema": "aud_mirror"}
        return {"Name": "DuckDB", "prod": profile}, variables
    variables["SI_WAREHOUSE_URL"] = f"postgresql://etl_craft:{password}@warehouse:5432/support_insights"
    return {"Name": "Postgres", "prod": {
        "Jdbc_url": "jdbc:postgresql://warehouse:5432/support_insights", "Schema": "aud_mirror",
        "User": "etl_craft", "Auth_mode": "PASSWORD", "Secret": "WAREHOUSE_SECRET",
    }}, variables


def engine_variables() -> dict[str, str]:
    """The Engine DB's address, user and password: ``SI_ENGINE_URL``'s, or compose's own server."""
    if not os.environ.get("SI_ENGINE_URL"):
        return {"ENGINE_JDBC_URL": "jdbc:postgresql://engine:5432/etl_craft", "ENGINE_USER": "etl_craft",
                "ENGINE_PASSWORD": secrets.token_hex(24)}
    url = urlsplit(os.environ["SI_ENGINE_URL"])
    if url.scheme != "postgresql" or not (url.hostname and url.username and url.password and url.path.strip("/")):
        raise SystemExit("SI_ENGINE_URL is not a PostgreSQL address; expected "
                         "postgresql://USER:PASSWORD@HOST/DATABASE?sslmode=require")
    query = f"?{url.query}" if url.query else ""
    return {"ENGINE_JDBC_URL": f"jdbc:postgresql://{url.hostname}:{url.port or 5432}{url.path}{query}",
            "ENGINE_USER": unquote(url.username), "ENGINE_PASSWORD": unquote(url.password)}


def connector(warehouse: dict, engine: dict[str, str]) -> dict:
    config = yaml.safe_load((ROOT / "project/craft-connector.yml").read_text())
    for section in config.values():
        if isinstance(section, dict):
            for profile in PROFILES:
                section.pop(profile, None)
    config["Object_stores"] = {"lake-prod": config["Object_stores"]["lake-prod"]}
    config["Object_stores"]["lake-prod"]["Endpoint"] = "http://minio-lake:9000"
    config["Orchestration"]["prod"]["Email"]["Host"] = "mailpit"
    config["Engine"]["prod"] |= {"Listen_jdbc_url": engine["ENGINE_JDBC_URL"], "User": engine["ENGINE_USER"]}
    config["Warehouse"] = warehouse
    config["Cloning"]["prod"]["Enabled"] = warehouse["Name"] not in ("Snowflake", "Databricks")
    # Compose's default bridge networks; the UI sits behind no proxy here.
    config["Docs_site"].pop("Trusted_proxies", None)
    return config


def main() -> int:
    if len(sys.argv) != 3 or sys.argv[1] not in WAREHOUSES:
        print(f"usage: compose_connector.py {'|'.join(WAREHOUSES)} OUT_DIR", file=sys.stderr)
        return 2
    out = Path(sys.argv[2])
    section, variables = warehouse_section(sys.argv[1])
    engine = engine_variables()
    with (out / "env").open("a") as env:
        # Single quotes: compose would expand a dollar sign in a password.
        env.writelines(f"{name}='{value}'\n" for name, value in (engine | variables).items())
    config = connector(section, engine)
    (out / "craft-connector.yml").write_text(yaml.safe_dump(config, sort_keys=False))
    bootstrap = {**config, "Orchestration": {k: v for k, v in config["Orchestration"].items() if k != "Project"}}
    bootstrap["Orchestration"]["prod"] = {k: v for k, v in config["Orchestration"]["prod"].items() if k != "Email"}
    (out / "bootstrap.yml").write_text(yaml.safe_dump(bootstrap, sort_keys=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
