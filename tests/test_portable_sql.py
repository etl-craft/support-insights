"""Shared project scripts parse on each supported warehouse."""

import csv
import re
import unittest
from pathlib import Path

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

from etl_craft.config.project import WAREHOUSE_KEYS

ROOT = Path(__file__).parents[1]
SQL = ROOT / "project/sql_scripts"
RULES = ROOT / "project/config/business_rules.csv"
DIALECTS = {
    "trino_iceberg": "trino",
    "postgres": "postgres",
    "duckdb": "duckdb",
    "snowflake_iceberg": "snowflake",
    "databricks_iceberg": "databricks",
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
    sql = sql.replace("$$rows_in_scope", "pre_ods.customer_support_stage")
    return re.sub(r"\$\$watermark(?:_max)?\b", "TIMESTAMP '2026-01-01 00:00:00'", sql)


def portable_violations(sql_text, dialect):
    """Return portability violations for SQL that must run on every warehouse."""
    try:
        statements = sqlglot.parse(render_macros(sql_text), read=dialect)
    except SqlglotError as error:
        return [str(error)]
    if not statements or any(not s or isinstance(s, exp.Command) for s in statements):
        return ["script used syntax SQLGlot could not parse"]
    issues = []
    for statement in statements:
        found = statement.find(*DIALECT_FUNCTIONS)
        if found is not None:
            issues.append(f"dialect-specific function: {found.sql(dialect=dialect)}")
        if any(
            table.catalog.lower() == "support_insights"
            for table in statement.find_all(exp.Table)
        ):
            issues.append("hardcoded support_insights catalog qualifier")
        if statement.find(exp.Execute) is not None:
            issues.append("Trino ALTER TABLE ... EXECUTE syntax")
    return issues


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
                    self.assertEqual(portable_violations(path.read_text(), dialect), [])

    def test_business_rule_sql_is_portable(self):
        with RULES.open(newline="") as stream:
            rows = list(csv.DictReader(stream))
        self.assertTrue(rows)
        for row in rows:
            sql_text = row["BUSINESS_RULE_SQL"]
            for warehouse, dialect in DIALECTS.items():
                with self.subTest(rule=row["BUSINESS_RULE_NAME"], warehouse=warehouse):
                    self.assertEqual(portable_violations(sql_text, dialect), [])

    def test_portable_check_rejects_trino_only_syntax(self):
        for bad_sql in (
            "SELECT from_iso8601_timestamp('2026-01-01T00:00:00Z')",
            "SELECT TRY_CAST(x AS BIGINT) FROM t",
            "ALTER TABLE ods.interactions EXECUTE optimize(file_size_threshold => '128MB')",
            "SELECT date_diff('second', a, b) FROM t",
            "SELECT * FROM support_insights.ods.interactions",
        ):
            with self.subTest(sql=bad_sql):
                self.assertTrue(
                    any(portable_violations(bad_sql, d) for d in DIALECTS.values()),
                    f"expected portability check to reject: {bad_sql}",
                )

    def test_managed_select_variants_parse_in_their_dialects(self):
        for path in sorted(SQL.glob("*.*.sql")):
            stem, warehouse = path.stem.rsplit(".", 1)
            if not stem.endswith(("_cdc_to_preods", "_view")):
                continue
            with self.subTest(file=path.name):
                statements = self.parse_script(path, DIALECTS[warehouse])
                self.assertEqual(len(statements), 1)
                self.assertIsInstance(statements[0], exp.Select)

    def test_every_variant_exists_for_every_warehouse(self):
        variants = {}
        for path in SQL.glob("*.*.sql"):
            stem, warehouse = path.stem.rsplit(".", 1)
            variants.setdefault(stem, set()).add(warehouse)
        self.assertTrue(variants)
        for stem, warehouses in sorted(variants.items()):
            with self.subTest(script=stem):
                missing = set() if (SQL / f"{stem}.sql").exists() else DIALECTS.keys() - warehouses
                self.assertEqual(missing, set())
                self.assertLessEqual(warehouses, DIALECTS.keys())
