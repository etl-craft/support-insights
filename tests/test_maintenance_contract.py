"""Every lake table is named explicitly and every maintenance task refuses automatic retry."""

import csv
import re
import unittest
from pathlib import Path

import yaml

ROOT = Path(__file__).parents[1] / "project"


class MaintenanceContract(unittest.TestCase):
    def test_explicit_table_list_covers_the_lake(self):
        with (ROOT / "config/tables.csv").open() as stream:
            rows = [row for row in csv.DictReader(stream) if row["OBJECT_KIND"] != "VIEW"]
        # Only Trino can apply these periods. Anywhere else, one of them fails the daily purge.
        periods = {row["SNAPSHOT_RETENTION_DAYS"] + row["ORPHAN_RETENTION_DAYS"] for row in rows}
        self.assertEqual(periods, {""})
        mirrored = [row for row in rows if row["SCHEMA_NAME"] == "aud_mirror"]
        self.assertTrue(mirrored)
        tables = {
            row["SCHEMA_NAME"] + "." + row["TABLE_NAME"]
            for row in rows
            if row["SCHEMA_NAME"] != "aud_mirror"
        }
        tables.add("lnd.gamma_object_events")
        statements = {}
        for path in (ROOT / "sql_scripts").glob("maintenance_*.trino_iceberg.sql"):
            for table, operation in re.findall(
                r"ALTER TABLE ([\w.]+)\s+EXECUTE (\w+)\(", path.read_text()
            ):
                statements.setdefault(table, []).append(operation)
        mirror = {table for table in statements if table.startswith("aud_mirror.")}
        self.assertEqual(set(statements) - mirror, tables)
        cloned = yaml.safe_load((ROOT / "craft-connector.yml").read_text())["Cloning"]["Scope"]
        self.assertEqual(mirror, {f"aud_mirror.{table.lower()}" for table in cloned})
        self.assertLessEqual({"aud_mirror." + row["TABLE_NAME"] for row in mirrored}, mirror)
        for table, operations in statements.items():
            self.assertEqual(
                operations,
                ["optimize", "expire_snapshots", "remove_orphan_files"],
                table,
            )

    def test_native_maintenance_has_the_same_explicit_tables(self):
        scripts = ROOT / "sql_scripts"
        for trino in sorted(scripts.glob("*.trino_iceberg.sql")):
            tables = set(re.findall(r"ALTER TABLE ([\w.]+)\s+EXECUTE", trino.read_text()))
            if not tables:
                continue
            stem = trino.name.removesuffix(".trino_iceberg.sql")
            with self.subTest(script=stem):
                postgres = scripts / f"{stem}.postgres.sql"
                duckdb = scripts / f"{stem}.duckdb.sql"
                self.assertEqual(
                    set(re.findall(r"^VACUUM \(ANALYZE\) ([\w.]+);$", postgres.read_text(), re.M)),
                    tables,
                )
                # On DuckDB the signal table is a view over the webhook's event files.
                self.assertEqual(
                    set(re.findall(r"^ANALYZE ([\w.]+);$", duckdb.read_text(), re.M)),
                    tables - {"lnd.gamma_object_events"},
                )
                self.assertIn("CHECKPOINT;", duckdb.read_text().splitlines())
                # A cloud platform shares the Engine DB's audit tables, so there are no copies to maintain.
                tables = {table for table in tables if not table.startswith("aud_mirror.")}
                databricks = (scripts / f"{stem}.databricks_iceberg.sql").read_text()
                for command in ("OPTIMIZE", "VACUUM"):
                    named = re.findall(rf"^{command} ([\w.]+);$", databricks, re.M)
                    self.assertEqual(sorted(named), sorted(tables), command)
                snowflake = (scripts / f"{stem}.snowflake_iceberg.sql").read_text()
                named = re.findall(
                    r"^ALTER ICEBERG TABLE ([\w.]+)\s+SET DATA_RETENTION_TIME_IN_DAYS = [01];$", snowflake, re.M
                )
                self.assertEqual(sorted(named), sorted(tables))
                self.assertFalse((scripts / f"{stem}.sql").exists())

    def test_nightly_maintenance_has_no_retry(self):
        with (ROOT / "config/tasks.csv").open() as stream:
            tasks = {
                row["TASK_CODE"]
                for row in csv.DictReader(stream)
                if row["PIPELINE_CODE"] == "SI_MAINTENANCE"
            }
        self.assertTrue(tasks)
        with (ROOT / "config/task_parameters.csv").open() as stream:
            retry = {
                row["TASK_CODE"]: row["PARAMETER_VALUE"]
                for row in csv.DictReader(stream)
                if row["PIPELINE_CODE"] == "SI_MAINTENANCE"
                and row["PARAMETER_NAME"] == "RETRY_ON"
            }
        self.assertEqual(retry, dict.fromkeys(tasks, "NONE"))
        with (ROOT / "config/pipelines.csv").open() as stream:
            row = next(
                row
                for row in csv.DictReader(stream)
                if row["PIPELINE_CODE"] == "SI_MAINTENANCE"
            )
        self.assertEqual(row["RUN_SCHEDULE"], "0 2 * * *")
        self.assertEqual(row["SCHEDULE_TIMEZONE"], "UTC")

    def test_object_events_expire_hourly_without_retry(self):
        script = (ROOT / "sql_scripts/expire_object_event_snapshots.trino_iceberg.sql").read_text()
        self.assertEqual(
            re.findall(r"ALTER TABLE ([\w.]+) EXECUTE (\w+)\(retention_threshold => '(\w+)'", script),
            [("lnd.gamma_object_events", "expire_snapshots", "1h")],
        )
        self.assertIn("expire_snapshots_min_retention = '1h'", script)
        with (ROOT / "config/pipelines.csv").open() as stream:
            row = next(
                row
                for row in csv.DictReader(stream)
                if row["PIPELINE_CODE"] == "SI_EVENT_MAINTENANCE"
            )
        self.assertEqual((row["RUN_SCHEDULE"], row["OVERLAP_POLICY"]), ("40 * * * *", "SKIP"))
        with (ROOT / "config/task_parameters.csv").open() as stream:
            retry = [
                row["PARAMETER_VALUE"]
                for row in csv.DictReader(stream)
                if row["PIPELINE_CODE"] == "SI_EVENT_MAINTENANCE"
                and row["PARAMETER_NAME"] == "RETRY_ON"
            ]
        self.assertEqual(retry, ["NONE"])
