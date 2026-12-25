"""Write the connector of a one-shot compose run (S8.L) from project/craft-connector.yml.

    compose_connector.py postgres|duckdb OUT_DIR

The project's connector is the source: every orchestration, retention, cloning and docs setting
stays as the team wrote it. Only what is the deployment's changes: the PROD profile alone is kept,
the Engine DB, warehouse, object store and mail hosts point at infra/compose's services, and the
warehouse section names PostgreSQL or DuckDB. OUT_DIR gets craft-connector.yml and bootstrap.yml
(the same without Orchestration.Project, for the admin's bootstrap before the project exists).
"""

import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).parents[1]
PROFILES = ("dev", "sit", "uat")
WAREHOUSES = {
    "postgres": {
        "Name": "Postgres",
        "prod": {
            "Jdbc_url": "jdbc:postgresql://warehouse:5432/warehouse",
            "Schema": "aud_mirror",
            "User": "etl_craft",
            "Auth_mode": "PASSWORD",
            "Secret": "WAREHOUSE_SECRET",
        },
    },
    "duckdb": {
        "Name": "DuckDB",
        "prod": {"Jdbc_url": "jdbc:duckdb:/warehouse/warehouse.duckdb", "Schema": "aud_mirror"},
    },
}


def connector(warehouse: str) -> dict:
    config = yaml.safe_load((ROOT / "project/craft-connector.yml").read_text())
    for section in config.values():
        if isinstance(section, dict):
            for profile in PROFILES:
                section.pop(profile, None)
    config["Object_stores"] = {"lake-prod": config["Object_stores"]["lake-prod"]}
    config["Object_stores"]["lake-prod"]["Endpoint"] = "http://minio-lake:9000"
    config["Orchestration"]["prod"]["Email"]["Host"] = "mailpit"
    config["Engine"]["prod"]["Listen_jdbc_url"] = "jdbc:postgresql://engine:5432/etl_craft"
    config["Warehouse"] = WAREHOUSES[warehouse]
    # Compose's default bridge networks; the UI sits behind no proxy here.
    config["Docs_site"].pop("Trusted_proxies", None)
    return config


def main() -> int:
    if len(sys.argv) != 3 or sys.argv[1] not in WAREHOUSES:
        print(f"usage: compose_connector.py {'|'.join(WAREHOUSES)} OUT_DIR", file=sys.stderr)
        return 2
    out = Path(sys.argv[2])
    config = connector(sys.argv[1])
    (out / "craft-connector.yml").write_text(yaml.safe_dump(config, sort_keys=False))
    bootstrap = {**config, "Orchestration": {k: v for k, v in config["Orchestration"].items() if k != "Project"}}
    bootstrap["Orchestration"]["prod"] = {k: v for k, v in config["Orchestration"]["prod"].items() if k != "Email"}
    (out / "bootstrap.yml").write_text(yaml.safe_dump(bootstrap, sort_keys=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
