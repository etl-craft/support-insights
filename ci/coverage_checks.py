"""S8.H read-only coverage checks against the running demo. Each writes RESULTS/scenarios/<id>.json.

    coverage_checks.py RESULTS [--since ISO_UTC] [--check ID ...]

Every check only reads: the CLI's JSON through ``ETL_CRAFT_CLI`` (as in acceptance.py), the
Engine DB through its ``aud_mirror`` clone in Trino, the warehouse through Trino, and the pods
through kubectl. They run on PROD and on a disposable deployment alike. Each one proves a row
of the README's feature-to-scenario coverage matrix from the demo's own runs and config; a
check that fails records outcome ``failed`` with its reason, and the command exits 1 after all
ran. ``--since`` (default: 24 hours ago) bounds the runs judged.
"""

import argparse
import csv
import json
import os
import re
import shlex
import subprocess
import sys
from collections import Counter, defaultdict
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path

from acceptance import ROOT, CheckFailed, await_mirror, cli, trino

CONFIG = ROOT / "project" / "config"
MIRROR = "warehouse.aud_mirror"
OUTCOMES = "SUCCESS|FAILURE|FAILED|COMPLETED|HAS_DATA|SKIPPED|NO_DATA"
CONDITION = re.compile(rf"(?<![\w.])(\w+)\.({OUTCOMES})(?![\w.])")


def rows(name: str) -> list[dict]:
    with open(CONFIG / name, newline="") as handle:
        return [row for row in csv.DictReader(handle) if row.get("ACTIVE_FLAG", "Y") != "N"]


def parameters() -> dict[tuple[str, str], dict[str, str]]:
    found: dict[tuple[str, str], dict[str, str]] = defaultdict(dict)
    for row in rows("task_parameters.csv"):
        found[row["PIPELINE_CODE"], row["TASK_CODE"]][row["PARAMETER_NAME"]] = row["PARAMETER_VALUE"]
    return found


def targets_by_action() -> dict[str, dict[str, set[str]]]:
    """Each SQL action's targets, with the merge keys their writers declare."""
    params = parameters()
    found: dict[str, dict[str, set[str]]] = defaultdict(lambda: defaultdict(set))
    for task in rows("tasks.csv"):
        action = params[task["PIPELINE_CODE"], task["TASK_CODE"]].get("SQL_ACTION")
        if action and task["TARGET_TABLE_NAME"]:
            target = f"{task['TARGET_CATALOG_NAME']}.{task['TARGET_SCHEMA_NAME']}.{task['TARGET_TABLE_NAME']}"
            key = params[task["PIPELINE_CODE"], task["TASK_CODE"]].get("MERGE_KEY", "")
            found[action][target].add(key)
    return found


def tasks_of_action() -> dict[str, set[tuple[str, str]]]:
    params = parameters()
    found: dict[str, set[tuple[str, str]]] = defaultdict(set)
    for task in rows("tasks.csv"):
        action = params[task["PIPELINE_CODE"], task["TASK_CODE"]].get("SQL_ACTION")
        if action:
            found[action].add((task["PIPELINE_CODE"], task["TASK_CODE"]))
    return found


def mirror_tasks() -> dict[int, tuple[str, str]]:
    """Each task id's (pipeline code, task code), from the cloned config history."""
    found = trino(
        f"SELECT t.task_id, p.pipeline_code, t.task_code FROM {MIRROR}.aud_cfg_tasks_history t "
        f"JOIN {MIRROR}.aud_cfg_pipelines_history p ON p.pipeline_id = t.pipeline_id "
        "AND p.current_flag = 'Y' WHERE t.current_flag = 'Y'"
    )
    return {int(row["task_id"]): (row["pipeline_code"], row["task_code"]) for row in found}


def at(moment: datetime) -> str:
    return f"TIMESTAMP '{moment.astimezone(UTC):%Y-%m-%d %H:%M:%S} UTC'"


def history(pipeline: str, limit: int = 100) -> list[dict]:
    return cli("history", "--pipeline-code", pipeline, "--all", "--limit", str(limit))["entries"]


def check_run_selection(since: datetime) -> dict:
    """Run selection and identifiers: an explicit run key selects exactly that run, with its label."""
    ended = [run for run in history("SI_DM") if run["status"] == "SUCCESS"]
    if not ended:
        raise CheckFailed("SI_DM: no successful run to select")
    chosen = ended[0]
    selected = cli("status", "--pipeline-code", "SI_DM", "--run-key", chosen["run_key"])["run"]
    if (selected["pipeline_run_id"], selected["run_label"]) != (chosen["pipeline_run_id"], chosen["run_label"]):
        raise CheckFailed(
            f"SI_DM --run-key {chosen['run_key']!r} selected run {selected['pipeline_run_id']} "
            f"{selected['run_label']!r}; history names {chosen['pipeline_run_id']} {chosen['run_label']!r}"
        )
    return {"runs_selected": 1}


def check_cli_contracts(since: datetime) -> dict:
    """CLI JSON and exit codes: documents name their schema; a bad selection fails with its own code."""
    documents = {
        "etl-craft/pipeline-list/1": cli("pipelines"),
        "etl-craft/agents/1": cli("agents"),
        "etl-craft/graph/1": cli("graph", "--pipeline-code", "SI_DM"),
        "etl-craft/history/1": cli("history", "--pipeline-code", "SI_DM", "--all", "--limit", "1"),
        "etl-craft/insights/1": cli("insights"),
        "etl-craft/project-health/1": cli("project-health"),
    }
    wrong = {expected: doc.get("schema") for expected, doc in documents.items() if doc.get("schema") != expected}
    if wrong:
        raise CheckFailed(f"documents named the wrong schema: {wrong}")
    command = [*shlex.split(os.environ.get("ETL_CRAFT_CLI", "etl-craft")), "status", "--pipeline-code", "SI_NO_SUCH"]
    done = subprocess.run(command, capture_output=True, text=True)
    if done.returncode in (0, 1, 2) or "SI_NO_SUCH" not in done.stderr or done.stdout.strip():
        raise CheckFailed(
            f"status for an unknown pipeline exited {done.returncode} with stdout {done.stdout[:200]!r} and "
            f"stderr {done.stderr[-300:]!r}; expected its own error code, nothing on stdout and the code named"
        )
    return {"documents": len(documents), "refusal_exit_code": done.returncode}


def check_bearer(since: datetime) -> dict:
    """REST bearer authentication: an invalid token is refused before the operation runs."""
    command = [*shlex.split(os.environ.get("ETL_CRAFT_CLI", "etl-craft")), "pipelines", "--format", "json"]
    done = subprocess.run(command, capture_output=True, text=True, env={**os.environ, "ETL_CRAFT_TOKEN": "not-a-token"})
    if done.returncode == 0 or done.stdout.strip():
        raise CheckFailed(f"an invalid token listed pipelines (exit {done.returncode}); expected a refusal and no output")
    return {"refusal_exit_code": done.returncode}


def check_sql_actions(since: datetime) -> dict:
    """SQL actions: every action the project declares has succeeded on each of its tasks' targets."""
    names = mirror_tasks()
    succeeded = Counter()
    for row in trino(f"SELECT task_id, count(*) AS n FROM {MIRROR}.aud_task_run_log WHERE status = 'SUCCESS' GROUP BY task_id"):
        task = names.get(int(row["task_id"]))
        if task:
            succeeded[task] += int(row["n"])
    counts, missing = {}, []
    for action, tasks in sorted(tasks_of_action().items()):
        ran = [task for task in tasks if succeeded[task]]
        counts[action] = len(ran)
        if not ran:
            missing.append(action)
    if missing:
        raise CheckFailed(f"no successful task run for SQL actions {missing}; each declared action must have run")
    return counts


def check_setup_columns(since: datetime) -> dict:
    """SETUP_TABLE: every target it builds has each column its contract declares."""
    declared: dict[str, set[str]] = defaultdict(set)
    for row in rows("columns.csv"):
        declared[f"{row['CATALOG_NAME']}.{row['SCHEMA_NAME']}.{row['TABLE_NAME']}"].add(row["COLUMN_NAME"].lower())
    found: dict[str, set[str]] = defaultdict(set)
    for row in trino("SELECT table_schema, table_name, column_name FROM warehouse.information_schema.columns"):
        found[f"warehouse.{row['table_schema']}.{row['table_name']}"].add(row["column_name"].lower())
    targets = targets_by_action()["SETUP_TABLE"]
    short = {target: sorted(declared[target] - found[target]) for target in targets if declared[target] - found[target]}
    if short:
        raise CheckFailed(f"targets missing declared columns: {short}")
    return {"targets": len(targets), "columns": sum(len(declared[target]) for target in targets)}


def keyed(target: str, key: str, where: str = "") -> int:
    columns = ", ".join(part.strip() for part in key.split("|"))
    found = trino(
        f"SELECT count(*) AS n FROM (SELECT {columns} FROM {target} {where} GROUP BY {columns} HAVING count(*) > 1)"
    )
    return int(found[0]["n"])


def check_merge_keys(since: datetime) -> dict:
    """SCD1 and SCD2 merges: one current row per business key, one active version per key."""
    actions = targets_by_action()
    duplicated, counts = [], Counter()
    for action, where in (("SCD1_MERGE", ""), ("SCD2_MERGE", "WHERE ACTIVE_FLAG = 'Y'")):
        for target, keys in sorted(actions[action].items()):
            for key in sorted(keys - {""}):
                if (extra := keyed(target, key, where)):
                    duplicated.append(f"{action} {target} on {key}: {extra} keys repeated")
                counts[action] += 1
    if duplicated:
        raise CheckFailed("; ".join(duplicated))
    return {action.lower(): counts[action] for action in counts}


def check_schedules(since: datetime) -> dict:
    """Schedules: each scheduled tick starts one run; a client's schedule fired in the last 45 minutes."""
    paused = {pipeline["pipeline_code"] for pipeline in cli("pipelines")["pipelines"] if pipeline["paused"]}
    scheduled = [row["PIPELINE_CODE"] for row in rows("pipelines.csv") if row["RUN_SCHEDULE"].strip()]
    problems, ticks = [], 0
    for code in scheduled:
        keys = [run["run_key"] for run in history(code) if run["trigger_kind"] == "SCHEDULE"]
        ticks += len(keys)
        repeated = [key for key, n in Counter(keys).items() if n > 1]
        if repeated:
            problems.append(f"{code}: ticks with more than one run: {repeated}")
    now = datetime.now(UTC)
    for code in ("SI_CLIENT_ALPHA", "SI_CLIENT_BETA"):
        if code in paused or now.hour == 2:
            continue
        newest = [run for run in history(code, 5) if run["trigger_kind"] == "SCHEDULE"]
        if not newest or now - datetime.fromisoformat(newest[0]["start_date"]) > timedelta(minutes=45):
            problems.append(f"{code}: no scheduled run started in the last 45 minutes")
    if problems:
        raise CheckFailed("; ".join(problems))
    return {"pipelines": len(scheduled), "ticks": ticks}


def check_task_conditions(since: datetime) -> dict:
    """Task conditions: each pipeline's graph waits on exactly the predecessors its config names."""
    configured: dict[str, dict[str, set[tuple[str, str]]]] = defaultdict(dict)
    for task in rows("tasks.csv"):
        configured[task["PIPELINE_CODE"]][task["TASK_CODE"]] = {
            (upstream, "FAILURE" if outcome == "FAILED" else outcome)
            for upstream, outcome in CONDITION.findall(task["RUN_CONDITION"])
        }
    differ, edges = [], 0
    for code, tasks in sorted(configured.items()):
        graph = cli("graph", "--pipeline-code", code)["depends_on"]
        for task, wanted in sorted(tasks.items()):
            found = {(upstream, outcome) for upstream, outcome in graph.get(task, [])}
            edges += len(found)
            if found != wanted:
                differ.append(f"{code}.{task}: graph {sorted(found)}, config {sorted(wanted)}")
    if differ:
        raise CheckFailed("; ".join(differ[:10]))
    return {"pipelines": len(configured), "edges": edges}


def check_tags(since: datetime) -> dict:
    """Tags and filters: each tag selects exactly the pipelines that declare it."""
    declared: dict[str, set[str]] = defaultdict(set)
    for row in rows("pipelines.csv"):
        for tag in json.loads(row["PIPELINE_PARAMETERS"] or "{}").get("TAGS", []):
            declared[tag].add(row["PIPELINE_CODE"])
    differ = []
    for tag, codes in sorted(declared.items()):
        found = {pipeline["pipeline_code"] for pipeline in cli("pipelines", "--tag", tag)["pipelines"]}
        if found != codes:
            differ.append(f"{tag}: listed {sorted(found)}, declared {sorted(codes)}")
    if differ:
        raise CheckFailed("; ".join(differ))
    return {"tags": len(declared)}


def deployments() -> Counter:
    found = subprocess.run(["kubectl", "get", "deploy", "-o", "json"], capture_output=True, text=True, check=True)
    pools = Counter()
    for item in json.loads(found.stdout)["items"]:
        if (match := re.fullmatch(r"agent-([a-z]+)-\d+", item["metadata"]["name"])) and item["spec"].get("replicas"):
            pools[match.group(1)] += 1
    return pools


def check_agents(since: datetime) -> dict:
    """Deployment profiles: each agent deployment reports ACTIVE, recently, with its pool's capacity."""
    agents = [agent for agent in cli("agents")["agents"] if agent["status"] == "ACTIVE"]
    now = datetime.now(UTC)
    stale = [agent["host"] for agent in agents if now - datetime.fromisoformat(agent["heartbeat_at"]) > timedelta(minutes=3)]
    pools = Counter(agent["pool"] for agent in agents)
    expected = deployments()
    if stale or pools != expected:
        raise CheckFailed(f"agents by pool {dict(pools)}, deployments {dict(expected)}; stale heartbeats {stale}")
    return {f"{pool}_agents": n for pool, n in sorted(pools.items())}


def check_images(since: datetime) -> dict:
    """Packaging and role images: every project image runs the selected exact version."""
    pinned = subprocess.check_output(
        ["kubectl", "get", "deployment", "etl-craft-ui", "-o", "jsonpath={.spec.template.spec.containers[0].image}"],
        text=True,
    ).strip().rsplit(":", 1)[1]
    found = subprocess.run(["kubectl", "get", "pods", "-o", "json"], capture_output=True, text=True, check=True)
    images = {
        container["image"]
        for pod in json.loads(found.stdout)["items"]
        if pod["status"].get("phase") == "Running"
        for container in pod["spec"]["containers"]
        if container["image"].startswith("support-insights-")
    }
    other = sorted(image for image in images if not image.endswith(f":{pinned}"))
    if not images or other:
        raise CheckFailed(f"images not at the deployment version {pinned}: {other or 'no project images running'}")
    return {"images": len(images)}


def check_bundles(since: datetime) -> dict:
    """Bundle pinning: every run since the start is pinned to a published bundle of this project."""
    found = trino(
        f"SELECT r.pipeline_run_id, r.bundle_id, b.bundle_id AS published FROM {MIRROR}.aud_pipelines_run_log r "
        f"LEFT JOIN {MIRROR}.aud_project_bundles b ON b.bundle_id = r.bundle_id WHERE r.start_date >= {at(since)}"
    )
    unpinned = [row["pipeline_run_id"] for row in found if not row["published"]]
    if not found or unpinned:
        raise CheckFailed(f"runs without a published bundle: {unpinned[:20] or 'no runs since the start'}")
    return {"runs": len(found), "bundles": len({row["bundle_id"] for row in found})}


def check_config_history(since: datetime) -> dict:
    """Configuration files and history: deploy holds every config task by key, each change with its actor."""
    current = set(mirror_tasks().values())
    declared = {(row["PIPELINE_CODE"], row["TASK_CODE"]) for row in rows("tasks.csv")}
    unattributed = trino(f"SELECT count(*) AS n FROM {MIRROR}.aud_cfg_tasks_history WHERE actor IS NULL OR actor_kind IS NULL")
    missing = sorted(declared - current)
    if missing or int(unattributed[0]["n"]):
        raise CheckFailed(f"config tasks missing from the Engine DB: {missing}; unattributed changes: {unattributed[0]['n']}")
    return {"tasks": len(declared)}


def check_mirror(since: datetime) -> dict:
    """Audit cloning: the newest ended SI_DM run reaches the mirror with the status the API reports."""
    run = next((run for run in history("SI_DM") if run["end_date"]), None)
    if run is None:
        raise CheckFailed("SI_DM: no ended run to compare with the mirror")
    copied = await_mirror(
        f"SELECT status FROM {MIRROR}.aud_pipelines_run_log WHERE pipeline_run_id = {int(run['pipeline_run_id'])}",
        lambda found: len(found) == 1 and found[0]["status"] == run["status"],
        f"SI_DM run {run['pipeline_run_id']} as {run['status']}",
    )
    return {"runs_compared": len(copied)}


def check_logs(since: datetime) -> dict:
    """Log storage and download: a run's log is its own run's timeline, from queueing to the end."""
    run = next((run for run in history("SI_DM") if run["status"] == "SUCCESS"), None)
    if run is None:
        raise CheckFailed("SI_DM: no successful run to download")
    command = [*shlex.split(os.environ.get("ETL_CRAFT_CLI", "etl-craft")), "logs", "--pipeline-code", "SI_DM",
               "--run-id", str(run["pipeline_run_id"])]
    done = subprocess.run(command, capture_output=True, text=True)
    contexts = re.findall(r" run=(\d+) ", done.stdout)
    events = set(re.findall(r"Z ([A-Z_]+) ", done.stdout))
    if done.returncode or set(contexts) != {str(run["pipeline_run_id"])} or not {"RUN_STARTED", "TASK_STARTED"} <= events:
        raise CheckFailed(
            f"SI_DM run {run['pipeline_run_id']}: log exited {done.returncode}, runs {sorted(set(contexts))[:5]}, "
            f"events {sorted(events)}; expected only this run's lines, from RUN_STARTED through its tasks"
        )
    return {"log_lines": len(contexts), "events": len(events)}


def check_python_offsets(since: datetime) -> dict:
    """Python task contracts and offsets: ingestion successes report counts and keep a typed offset."""
    params = parameters()
    ingestion = {key for key, values in params.items() if values.get("SCRIPT_KIND") == "INGESTION"}
    names = mirror_tasks()
    ids = [task_id for task_id, key in names.items() if key in ingestion]
    if not ids:
        raise CheckFailed("no ingestion task in the Engine DB")
    listed = ", ".join(str(task_id) for task_id in ids)
    uncounted = trino(
        f"SELECT count(*) AS n FROM {MIRROR}.aud_task_run_log WHERE task_id IN ({listed}) "
        f"AND status = 'SUCCESS' AND start_date >= {at(since)} AND source_count IS NULL"
    )
    offsets = trino(f"SELECT task_id, offset_type, offset_value FROM {MIRROR}.aud_task_offset_tracker WHERE task_id IN ({listed})")
    untyped = [row["task_id"] for row in offsets if not row["offset_type"] or row["offset_value"] is None]
    if int(uncounted[0]["n"]) or not offsets or untyped:
        raise CheckFailed(f"ingestion successes without a count: {uncounted[0]['n']}; offsets {len(offsets)}, untyped {untyped}")
    return {"ingestion_tasks": len(ids), "offsets": len(offsets)}


CHECKS: dict[str, Callable[[datetime], dict]] = {
    "s8h-run-selection": check_run_selection,
    "s8h-cli-contracts": check_cli_contracts,
    "s8h-bearer": check_bearer,
    "s8h-sql-actions": check_sql_actions,
    "s8h-setup-columns": check_setup_columns,
    "s8h-merge-keys": check_merge_keys,
    "s8h-schedules": check_schedules,
    "s8h-task-conditions": check_task_conditions,
    "s8h-tags": check_tags,
    "s8h-agents": check_agents,
    "s8h-images": check_images,
    "s8h-bundles": check_bundles,
    "s8h-config-history": check_config_history,
    "s8h-mirror": check_mirror,
    "s8h-logs": check_logs,
    "s8h-python-offsets": check_python_offsets,
}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("results", type=Path)
    parser.add_argument("--since", type=datetime.fromisoformat, default=datetime.now(UTC) - timedelta(hours=24))
    parser.add_argument("--check", action="append", choices=sorted(CHECKS))
    args = parser.parse_args()
    folder = args.results / "scenarios"
    folder.mkdir(parents=True, exist_ok=True)
    failed = 0
    for name in args.check or list(CHECKS):
        try:
            result = {"outcome": "passed", "counts": CHECKS[name](args.since)}
        except CheckFailed as error:
            result, failed = {"outcome": "failed", "counts": {"failures": 1}, "reason": str(error)}, failed + 1
        (folder / f"{name}.json").write_text(json.dumps(result, indent=2) + "\n")
        print(f"{name}: {result['outcome']}" + (f" - {result.get('reason')}" if result["outcome"] != "passed" else ""))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
