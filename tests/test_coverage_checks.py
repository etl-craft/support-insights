"""Each S8.H coverage check fails when the demo differs from the project's config."""

import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[1]
sys.path.insert(0, str(ROOT / "ci"))

import coverage_checks as coverage  # noqa: E402

SINCE = datetime(2026, 12, 6, tzinfo=UTC)


def test_task_conditions_fail_when_the_graph_drops_a_configured_predecessor(monkeypatch):
    def graph(command, flag, code):
        configured = {
            task["TASK_CODE"]: [list(edge) for edge in coverage.CONDITION.findall(task["RUN_CONDITION"])]
            for task in coverage.rows("tasks.csv")
            if task["PIPELINE_CODE"] == code
        }
        if code == "SI_CLIENT_ALPHA":
            configured = {task: [] for task in configured}
        return {"depends_on": configured}

    monkeypatch.setattr(coverage, "cli", graph)
    with pytest.raises(coverage.CheckFailed, match=r"SI_CLIENT_ALPHA\.\w+: graph \[\], config"):
        coverage.check_task_conditions(SINCE)


def test_tags_fail_when_a_tag_selects_another_pipeline(monkeypatch):
    monkeypatch.setattr(coverage, "cli", lambda *args: {"pipelines": [{"pipeline_code": "SI_ELSEWHERE"}]})
    with pytest.raises(coverage.CheckFailed, match="listed \\['SI_ELSEWHERE'\\]"):
        coverage.check_tags(SINCE)


def test_merge_keys_fail_on_a_repeated_business_key(monkeypatch):
    monkeypatch.setattr(coverage, "warehouse", lambda sql: [{"n": "2" if "ods.interactions" in sql else "0"}])
    with pytest.raises(coverage.CheckFailed, match="SCD1_MERGE support_insights.ods.interactions on .*: 2 keys repeated"):
        coverage.check_merge_keys(SINCE)


def test_bundles_fail_on_an_unpinned_run(monkeypatch):
    monkeypatch.setattr(
        coverage,
        "audit",
        lambda sql: [
            {"pipeline_run_id": "7", "bundle_id": "abc", "published": "abc"},
            {"pipeline_run_id": "8", "bundle_id": None, "published": None},
        ],
    )
    with pytest.raises(coverage.CheckFailed, match=r"without a published bundle: \['8'\]"):
        coverage.check_bundles(SINCE)


def test_sql_actions_fail_when_a_declared_action_never_succeeded(monkeypatch):
    names = {1: ("SI_DM", "ods_to_dm")}
    monkeypatch.setattr(coverage, "audited_tasks", lambda: names)
    monkeypatch.setattr(coverage, "audit", lambda sql: [{"task_id": "1", "n": "3"}])
    with pytest.raises(coverage.CheckFailed, match="no successful task run for SQL actions .*SETUP_TABLE"):
        coverage.check_sql_actions(SINCE)


def test_config_history_fails_when_a_config_task_is_not_deployed(monkeypatch):
    monkeypatch.setattr(coverage, "audited_tasks", lambda: {})
    monkeypatch.setattr(coverage, "audit", lambda sql: [{"n": "0"}])
    with pytest.raises(coverage.CheckFailed, match="config tasks missing from the Engine DB: \\[\\('SI_"):
        coverage.check_config_history(SINCE)


def test_task_conditions_accept_failure_graph_label_for_failed_config(monkeypatch):
    monkeypatch.setattr(coverage, "rows", lambda name: [
        {"PIPELINE_CODE": "SI_EXAMPLE", "TASK_CODE": "notify", "RUN_CONDITION": "load.FAILED"},
    ])
    monkeypatch.setattr(coverage, "cli", lambda *args: {
        "depends_on": {"notify": [["load", "FAILURE"]]},
    })
    assert coverage.check_task_conditions(SINCE) == {"pipelines": 1, "edges": 1}
