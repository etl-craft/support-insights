"""Shared project scripts parse on each supported warehouse."""

import re
import unittest
from pathlib import Path

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

from etl_craft.config.project import WAREHOUSE_KEYS, script_variant
from etl_craft.core.errors import MetadataError

SQL = Path(__file__).parents[1] / "project/sql_scripts"
DIALECTS = {
    "trino_iceberg": "trino",
    "postgres": "postgres",
    "duckdb": "duckdb",
    "snowflake": "snowflake",
    "databricks": "databricks",
}
DIALECT_FUNCTIONS = (
    exp.DateDiff,
    exp.FromISO8601Timestamp,
    exp.FromISO8601TimestampNanos,
    exp.RegexpLike,
    exp.SplitPart,
    exp.StrToTime,
    exp.Try,
    exp.TryCast,
)


def render_macros(sql):
    """Substitute values of the same syntactic kind as the engine's macro expansions."""
    sql = re.sub(r"\$\$rule_flags\([^)]*\)", "'sample_key'", sql)
    sql = sql.replace("$$pipeline_run_id_filter", "TRUE")
    return re.sub(r"\$\$watermark(?:_max)?\b", "TIMESTAMP '2026-01-01 00:00:00'", sql)


class PortableSQL(unittest.TestCase):
    def parse_script(self, path, dialect):
        try:
            statements = sqlglot.parse(render_macros(path.read_text()), read=dialect)
        except SqlglotError as error:
            self.fail(str(error))
        self.assertTrue(statements)
        self.assertTrue(
            all(
                statement and not isinstance(statement, exp.Command)
                for statement in statements
            ),
            "script used syntax SQLGlot could not parse",
        )
        return statements

    def test_base_scripts_are_portable(self):
        bases = []
        for path in sorted(SQL.glob("*.sql")):
            if "." in path.stem:
                self.assertIn(path.stem.rsplit(".", 1)[-1], WAREHOUSE_KEYS, path.name)
            else:
                bases.append(path)
        self.assertTrue(bases)
        for path in bases:
            for warehouse, dialect in DIALECTS.items():
                with self.subTest(file=path.name, warehouse=warehouse):
                    statements = self.parse_script(path, dialect)
                    for statement in statements:
                        self.assertIsNone(statement.find(*DIALECT_FUNCTIONS))
                        self.assertFalse(
                            any(
                                table.catalog.lower() == "warehouse"
                                for table in statement.find_all(exp.Table)
                            )
                        )
                        self.assertIsNone(statement.find(exp.Execute))

    def test_managed_select_variants_parse_in_their_dialects(self):
        for path in sorted(SQL.glob("*.*.sql")):
            stem, warehouse = path.stem.rsplit(".", 1)
            if not stem.endswith(("_cdc_to_preods", "_view")):
                continue
            with self.subTest(file=path.name):
                statements = self.parse_script(path, DIALECTS[warehouse])
                self.assertEqual(len(statements), 1)
                self.assertIsInstance(statements[0], exp.Select)

    def test_cloud_maintenance_uses_the_missing_variant_refusal(self):
        files = [f"sql_scripts/{path.name}" for path in SQL.glob("*.sql")]
        for file in sorted(SQL.glob("*.trino_iceberg.sql")):
            stem = file.name.removesuffix(".trino_iceberg.sql")
            if (
                not stem.startswith("maintenance_")
                and stem != "expire_object_event_snapshots"
            ):
                continue
            base = f"sql_scripts/{stem}.sql"
            for warehouse in ("snowflake", "databricks"):
                with self.subTest(file=base, warehouse=warehouse):
                    with self.assertRaisesRegex(
                        MetadataError, f"no SQL for warehouse {warehouse}"
                    ):
                        script_variant(base, files, lambda: warehouse)
