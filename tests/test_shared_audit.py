"""On a cloud platform nothing is cloned: the platform shares the audit tables, and the checks read them."""

import importlib
import sys
from pathlib import Path

import duckdb
import pytest

ROOT = Path(__file__).parents[1]
sys.path.insert(0, str(ROOT / "ci"))

import acceptance  # noqa: E402
import compose_connector  # noqa: E402


@pytest.mark.parametrize(
    ("name", "cloned"), [("Postgres", True), ("DuckDB", True), ("Snowflake", False), ("Databricks", False)]
)
def test_only_a_local_warehouse_gets_copies_of_the_audit_tables(name, cloned):
    engine = {"ENGINE_JDBC_URL": "jdbc:postgresql://engine:5432/etl_craft", "ENGINE_USER": "etl_craft"}
    config = compose_connector.connector({"Name": name, "prod": {}}, engine)
    assert config["Cloning"]["prod"]["Enabled"] is cloned


@pytest.mark.parametrize(
    ("warehouse", "moment", "text"),
    [("snowflake_iceberg", "TIMESTAMP_LTZ(6)", "VARCHAR"), ("databricks_iceberg", "TIMESTAMP", "STRING")],
)
def test_a_shared_audit_table_has_the_declared_columns_and_types(monkeypatch, warehouse, moment, text):
    monkeypatch.setenv("SI_WAREHOUSE", warehouse)
    monkeypatch.setenv("ENGINE_JDBC_URL", "jdbc:postgresql://engine.example/etl_craft")
    monkeypatch.syspath_prepend(str(ROOT / "tests"))
    sys.modules.pop("hosted", None)
    hosted = importlib.import_module("hosted")
    columns = [("upload_id", "BIGINT"), ("taken_at", "TIMESTAMP(6) WITH TIME ZONE"), ("account", "VARCHAR")]
    view = "CREATE OR REPLACE VIEW support_insights.aud_mirror.aud_uploads AS SELECT "
    assert hosted.view_sql("aud_uploads", columns, "shared.aud_uploads") == (
        f"{view}CAST(upload_id AS BIGINT) AS upload_id, CAST(taken_at AS {moment}) AS taken_at, "
        f"CAST(account AS {text}) AS account FROM shared.aud_uploads"
    )
    assert hosted.view_sql("aud_uploads", columns[:1], None) == (
        f"{view}CAST(NULL AS BIGINT) AS upload_id WHERE 1 = 0"
    )


@pytest.mark.parametrize(
    ("flags", "problem"),
    [
        ([], "1 accepted staged row(s) are not in ods.interactions"),
        ([{"status": "REJECT", "business_rule_key": "2", "flags": 2}], None),
        ([{"status": "REJECT", "business_rule_key": "1", "flags": 1}], "1 rejected staged row(s) reached ods.interactions"),
    ],
)
def test_the_reconciliation_judges_each_staged_row_by_the_rules_that_rejected_it(monkeypatch, flags, problem):
    """Row 1 is in the ODS and row 2 is not."""
    database = duckdb.connect()
    values = ", ".join(f"NULL AS {name}" for name in acceptance.ODS_VALUES)
    database.execute(f"""
        ATTACH ':memory:' AS support_insights;
        CREATE SCHEMA support_insights.pre_ods;
        CREATE SCHEMA support_insights.ods;
        CREATE TABLE support_insights.pre_ods.customer_support_stage AS
            SELECT r.row_id, 'BETA' AS load_source, 7 AS source_pipeline_run_id, 2 AS source_id,
                   'CLIENT_BETA-' || r.row_id AS source_system_identifier, {values}
            FROM (VALUES (1), (2)) AS r(row_id);
        CREATE TABLE support_insights.ods.interactions AS
            SELECT *, 'Y' AS active_flag, NULL AS etl_protection
            FROM support_insights.pre_ods.customer_support_stage WHERE row_id = 1;
    """)

    def rows(sql):
        found = database.execute(sql)
        return [dict(zip([c[0] for c in found.description], row, strict=True)) for row in found.fetchall()]

    monkeypatch.setattr(acceptance, "warehouse", rows)
    monkeypatch.setattr(acceptance, "await_audit", lambda *args: flags or [{"status": None, "business_rule_key": None, "flags": 1}])
    counts, problems = acceptance.ods_outcome("beta", 7, 1, 2, 0)
    assert (problem in problems) if problem else (problems == [])
    assert counts["staged"] == 2
    assert counts.get("reject_flags", 0) == sum(row["flags"] for row in flags)
