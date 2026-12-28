"""S8.F acceptance checks against the running demo. Each writes RESULTS/checks/<id>.json.

    acceptance.py RESULTS --since ISO_UTC [--target prod|disposable] [--check ID ...] [--audit only|skip]

``--since`` is when the acceptance run started: runs before it are not judged. The command line
is ``ETL_CRAFT_CLI`` (as in await_run.py); the warehouse and the platform are reached through
``runtime`` (``SI_RUNTIME``: the k3d demo or a one-shot compose stack per warehouse). A check
that fails records outcome ``failed`` with its reason, and the command exits 1 after all ran.
"""

import argparse
import json
import os
import re
import shlex
import socket
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from runtime import (
    AUDIT,
    CLOUD,
    INFORMATION_SCHEMA,
    ROOT,
    RUNTIME,
    WAREHOUSE,
    CheckFailed,
    at,
    audit,
    kill_host,
    memory_peak,
    run_in,
    set_service,
    set_warehouse,
    stack_mib,
    warehouse,
)

# Agent slots by pool: twelve one-slot agents on k3d; infra/compose runs two and three.
SLOTS = {"k3d": {"ingestion": 3, "warehouse": 9}, "compose": {"ingestion": 2, "warehouse": 3}}
CLIENTS = {"alpha": "SI_CLIENT_ALPHA", "beta": "SI_CLIENT_BETA", "gamma": "SI_CLIENT_GAMMA"}
ENDED_BADLY = {"FAILED", "CANCELLED", "LOST"}


def cli(*args: str) -> dict:
    command = [*shlex.split(os.environ.get("ETL_CRAFT_CLI", "etl-craft")), *args, "--format", "json"]
    done = subprocess.run(command, capture_output=True, text=True)
    if done.returncode:
        error = CheckFailed(f"etl-craft {' '.join(args)} exited {done.returncode}: {done.stderr.strip()[-400:]}")
        error.exit_code = done.returncode
        raise error
    return json.loads(done.stdout)


def runs_since(pipeline: str, since: datetime) -> list[dict]:
    entries = cli("history", "--pipeline-code", pipeline, "--all", "--limit", "100")["entries"]
    # A run that started earlier but ended in the window counts: Gamma always has a run waiting.
    return [
        run for run in entries
        if datetime.fromisoformat(run["start_date"]) >= since
        or (run.get("end_date") and datetime.fromisoformat(run["end_date"]) >= since)
    ]


def await_run(pipeline: str, since: datetime, minutes: int = 120) -> dict:
    """The run that reads a delivery made at ``since``, once it has ended.

    A scheduled client's is the first run started after it: up to 75 minutes later, because none
    starts between 02:00 and 03:00 UTC. Gamma always has a run waiting, so its is the first run
    that ended after it.
    """
    event = pipeline == CLIENTS["gamma"]
    deadline = time.monotonic() + minutes * 60
    while time.monotonic() < deadline:
        entries = cli("history", "--pipeline-code", pipeline, "--all", "--limit", "100")["entries"]
        def reads(run: dict) -> bool:
            if event:
                return bool(run["end_date"]) and datetime.fromisoformat(run["end_date"]) >= since
            return datetime.fromisoformat(run["start_date"]) >= since

        found = sorted(filter(reads, entries), key=lambda run: run["pipeline_run_id"])
        if found and found[0]["end_date"]:
            return found[0]
        time.sleep(10)
    raise CheckFailed(f"{pipeline}: no run reading the delivery at {since:%H:%M:%SZ} ended within {minutes} minutes")


def check_runs(since: datetime) -> dict:
    """Check 1: every run since the start ended well; each client and SI_DM succeeded."""
    counts = {"runs": 0, "succeeded": 0, "skipped": 0}
    problems = []
    for pipeline in (*CLIENTS.values(), "SI_DM", "SI_REFERENCE", "SI_SETUP", "SI_VIEWS"):
        runs = runs_since(pipeline, since)
        counts["runs"] += len(runs)
        counts["succeeded"] += sum(run["status"] == "SUCCESS" for run in runs)
        counts["skipped"] += sum(run["status"] == "SKIPPED" for run in runs)
        problems += [f"{pipeline} run {r['pipeline_run_id']} ended {r['status']}" for r in runs if r["status"] in ENDED_BADLY]
        if pipeline != "SI_SETUP" and not any(run["status"] == "SUCCESS" for run in runs):
            problems.append(f"{pipeline}: no run since {since:%H:%M:%SZ} ended SUCCESS")
        for run in runs:
            if run["status"] != "SUCCESS":
                continue
            tasks = cli("status", "--pipeline-code", pipeline, "--run-id", str(run["pipeline_run_id"]))["tasks"]
            problems += [
                f"{pipeline} run {run['pipeline_run_id']} task {t['task_code']} is {t['status']}"
                for t in tasks if t["status"] in ENDED_BADLY
            ]
    if problems:
        raise CheckFailed("; ".join(problems))
    return counts


def check_incremental(since: datetime) -> dict:
    """Check 3: a second batch is read from the stored offsets, and history has one active version a key."""
    del since
    before = {client: cli("offset", "--pipeline-code", p, "--task-code", f"{client}_source_to_lnd")["offset_value"]
              for client, p in CLIENTS.items() if client != "gamma"}
    for client in CLIENTS:
        generate(client)
    # Runs that start once every batch is delivered read them all.
    delivered = datetime.now(UTC)
    counts: dict[str, int] = {}
    problems = []
    for client, pipeline in CLIENTS.items():
        run = await_run(pipeline, delivered)
        if run["status"] != "SUCCESS":
            problems.append(f"{pipeline} run {run['pipeline_run_id']} after the second batch ended {run['status']}")
            continue
        tasks = {t["task_code"]: t for t in cli("status", "--pipeline-code", pipeline, "--run-id", str(run["pipeline_run_id"]))["tasks"]}
        landed = tasks[f"{client}_source_to_lnd"]["rows_written"] or 0
        after = None if client == "gamma" else cli(
            "offset", "--pipeline-code", pipeline, "--task-code", f"{client}_source_to_lnd")["offset_value"]
        counts[f"{client}_rows_landed"] = landed
        if not landed:
            problems.append(f"{pipeline} run {run['pipeline_run_id']}: the second batch landed no rows")
        # Gamma reads new objects by event key, not a stored offset; check 9 proves its key consumption.
        if client != "gamma" and after == before[client]:
            problems.append(f"{client}_source_to_lnd: offset stayed {before[client]!r}; expected it to advance")
        doubled = warehouse(
            f"SELECT count(*) AS keys FROM (SELECT source_system_identifier FROM support_insights.prs.client_{client}_cs_data "
            "WHERE active_flag = 'Y' GROUP BY source_system_identifier HAVING count(*) > 1)"
        )[0]["keys"]
        counts[f"{client}_keys_with_two_active_versions"] = int(doubled)
        if int(doubled):
            problems.append(f"prs.client_{client}_cs_data: {doubled} key(s) have two active versions; expected one")
    if problems:
        raise CheckFailed("; ".join(problems))
    return counts


def check_views(since: datetime) -> dict:
    """Check 5: both views have every client's rows and match the independent live reference queries."""
    del since
    rows = {r["source_name"]: int(r["n"]) for r in warehouse(
        "SELECT source_name, count(*) AS n FROM support_insights.vw.customer_support_fact_view GROUP BY 1")}
    metrics = int(warehouse("SELECT count(*) AS n FROM support_insights.vw.data_metrics_view")[0]["n"])
    missing = [name for name in ("CLIENT_ALPHA", "CLIENT_BETA", "CLIENT_GAMMA") if not rows.get(name)]
    if missing or not metrics:
        raise CheckFailed(f"views: no fact rows for {missing or 'none'}; {metrics} metrics row(s)")
    if RUNTIME == "compose":
        done = run_in("controller", ["python", "-m", "unittest", "discover", "-v", "-s", "/checks/tests",
                                     "-p", "test_views.py", *VIEW_REFERENCES])
    else:
        done = trino_reference_queries()
    ran = done.stderr.count(" ... ")
    if done.returncode or not ran:
        raise CheckFailed(f"live view reference queries failed: {done.stderr.strip()[-600:]}")
    return {**{f"{name.lower()}_fact_rows": count for name, count in rows.items()}, "metrics_rows": metrics,
            "reference_checks": ran}


# The reference queries; comparison with the planted scenario fixture belongs to S8.F check 7.
VIEW_REFERENCES = ("-k", "test_stage_has_one_row_per_business_key_and_run",
                   "-k", "test_client_run_metrics_match_base_audit", "-k", "test_fact_measures_match_base_rows")


def trino_reference_queries() -> subprocess.CompletedProcess:
    """Run the live view tests in the generator image against Trino through a port-forward."""
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    forward = subprocess.Popen(["kubectl", "port-forward", "service/trino", f"{port}:8080", "--address", "127.0.0.1"],
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        time.sleep(3)
        image = subprocess.check_output(
            ["kubectl", "get", "deployment", "generator", "-o", "jsonpath={.spec.template.spec.containers[0].image}"],
            text=True,
        ).strip()
        done = subprocess.run(
            ["docker", "run", "--rm", "--network", "host", "--entrypoint", "python",
             "-e", "SI_TRINO_HOST=127.0.0.1", "-e", f"SI_TRINO_PORT={port}",
             "-v", f"{ROOT / 'tests'}:/app/tests:ro", "-v", f"{ROOT / 'project'}:/app/project:ro",
             image, "-m", "unittest", "discover", "-v", "-s", "tests", "-p", "test_views.py", *VIEW_REFERENCES],
            capture_output=True, text=True,
        )
    finally:
        forward.terminate()
    return done


def check_catalog(since: datetime) -> dict:
    """Check 6: the catalog builds; each client's lineage reaches the DM through SI_DM alone."""
    del since
    lineage = cli("lineage", "--table", "dm.customer_support_fact", "--upstream")
    upstream = {table for _, table, _ in lineage["upstream_tables"]}
    problems = [f"lineage of dm.customer_support_fact does not reach lnd.client_{c}_cs_data"
                for c in CLIENTS if f"lnd.client_{c}_cs_data" not in upstream]
    writers = {task for _, table, task in lineage["upstream_tables"] if table.startswith("ods.")}
    if writers != {"SI_DM.ods_to_dm"}:
        problems.append(f"the DM reads ODS through {sorted(writers)}; expected SI_DM.ods_to_dm only")
    every = cli("lineage")["lineages"]
    # Every SQL_SCRIPT reads "unmanaged"; only statements lineage could not parse are untraced.
    # Maintenance statements (VACUUM, CHECKPOINT, Iceberg procedures) have no lineage to trace.
    untraced = [f"{l['task']}: {l['error']}" for l in every if l.get("error") and l["error"] != "unmanaged"
                and not l["task"].startswith(("SI_MAINTENANCE.", "SI_EVENT_MAINTENANCE."))]
    problems += untraced
    copies = [l["task"] for l in every if l["task"].startswith("SI_REFERENCE.") and l["task"].endswith("_to_dwh")
              and "deletes" not in l["task"] and l["edges"]]
    if len(copies) != 5:
        problems.append(f"SI_REFERENCE traces {len(copies)} source-to-dwh copies; expected 5: {copies}")
    built = run_in("controller", ["etl-craft", "--project", "support_insights", "generate-docs", "--yes", "--with-warehouse",
                                  "--output", "/tmp/acceptance-catalog"])
    pages = next((int(w) for line in built.stdout.splitlines() if "wrote" in line
                  for w in line.split() if w.isdigit()), 0)
    if built.returncode or not pages:
        problems.append(f"generate-docs failed: {built.stdout.strip()[-300:]} {built.stderr.strip()[-300:]}")
    if problems:
        raise CheckFailed("; ".join(problems))
    return {"upstream_tables": len(upstream), "reference_copies": len(copies), "catalog_pages": pages}


def generate(client: str, rows: int = 1000) -> None:
    """Deliver one batch of ``rows`` source records."""
    done = run_in("generator", ["python", f"generators/client_{client}_data_generator.py", str(rows)])
    if done.returncode:
        raise CheckFailed(f"the {client} generator failed: {done.stderr.strip()[-300:]}")


def generator_python(code: str) -> Any:
    """Run ``code`` in the generator, which holds the source credentials; it prints one JSON line."""
    done = run_in("generator", ["python", "-c", code])
    if done.returncode:
        raise CheckFailed(f"generator snippet failed: {done.stderr.strip()[-400:]}")
    return json.loads(done.stdout.strip().splitlines()[-1])


def tasks_of(pipeline: str, run_id: int, view: dict | None = None) -> dict[str, dict]:
    """Each task's summary in a run: status, counts and task_run_id."""
    tasks = (view or cli("status", "--pipeline-code", pipeline, "--run-id", str(run_id)))["tasks"]
    return {t["task_code"]: (t["explanation"] or {}).get("task") or {"status": t["status"]} for t in tasks}


def api_status(pipeline: str, run_id: int) -> dict:
    """``status`` straight from the API: the command line takes a second or two to start, and a task can
    end in three."""
    command = shlex.split(os.environ["ETL_CRAFT_CLI"])
    base, project = (command[command.index(option) + 1] for option in ("--api", "--project"))
    query = urllib.parse.urlencode({"pipeline_code": pipeline, "run_id": run_id})
    request = urllib.request.Request(f"{base}/api/v1/projects/{project}/status?{query}",
                                     headers={"Authorization": f"Bearer {os.environ['ETL_CRAFT_TOKEN']}"})
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return json.load(response)
    except OSError as error:
        raise CheckFailed(f"{request.full_url}: {error}") from error


def await_audit(sql: str, ready: Callable[[list[dict]], bool], what: str, minutes: int = 15,
                read: Callable[[str], list[dict]] = audit) -> list[dict]:
    """Query the audit tables until ``ready``. Where etl-craft copies them, scheduled Cloning is daily,
    so each poll clones again to take rows committed after the previous clone."""
    command = [*shlex.split(os.environ.get("ETL_CRAFT_CLI", "etl-craft")), "clone", "--yes"]
    deadline = time.monotonic() + minutes * 60
    while True:
        done = None if CLOUD else subprocess.run(command, capture_output=True, text=True)
        if done and done.returncode:
            raise CheckFailed(f"etl-craft clone exited {done.returncode}: {done.stderr.strip()[-400:]}")
        rows = read(sql)
        if ready(rows):
            return rows
        if time.monotonic() > deadline:
            raise CheckFailed(f"the audit tables did not show {what} within {minutes} minutes")
        time.sleep(30)


def await_end(pipeline: str, run_id: int, minutes: int = 30) -> dict:
    deadline = time.monotonic() + minutes * 60
    while True:
        entries = cli("history", "--pipeline-code", pipeline, "--all", "--limit", "100")["entries"]
        run = next(r for r in entries if r["pipeline_run_id"] == run_id)
        if run["status"] in ("SUCCESS", "SKIPPED", *ENDED_BADLY):
            return run
        if time.monotonic() > deadline:
            raise CheckFailed(f"{pipeline} run {run_id} did not end within {minutes} minutes")
        time.sleep(10)


# The ODS business columns a client's stage row carries. A steward-protected ODS row keeps human
# values, so it is compared for presence only.
ODS_VALUES = ("agent_id", "interaction_date", "support_area_id", "interaction_status", "interaction_type",
              "customer_type_id", "handle_time", "work_time", "first_contact_resolution", "query_status",
              "solution_type", "customer_rating")
UNPROTECTED = "o.etl_protection LIKE '{\"cells\":{},%'"


# Landing keeps each client's own id; history keys it as CLIENT_<NAME>-<id>.
NATIVE_ID = {"alpha": "interaction_id", "beta": "support_identifier", "gamma": "ticket_identifier"}


def business_key(client: str) -> str:
    return f"'CLIENT_{client.upper()}-' || {NATIVE_ID[client]}"


class Replaced(CheckFailed):
    """A newer batch took the landing table before the run's own rows were counted."""


def history_counts(client: str, run_id: int, prs: dict) -> tuple[dict, list[str]]:
    """Landing against history: read = landed rows, duplicates = extra copies, one active version a key."""
    key = business_key(client)
    landed = warehouse(f"SELECT count(*) AS n, count(DISTINCT {key}) AS k "
                   f"FROM support_insights.lnd.client_{client}_cs_data WHERE pipeline_run_id = {run_id}")[0]
    rows, keys = int(landed["n"]), int(landed["k"])
    if not rows:
        raise Replaced(f"lnd.client_{client}_cs_data holds no rows of run {run_id}; a newer batch replaced it")
    inserted, updated = prs.get("insert_count") or 0, prs.get("update_count") or 0
    problems = []
    if prs.get("source_count") != rows:
        problems.append(f"{client}_lnd_to_prs read {prs.get('source_count')}; landing holds {rows}")
    if (prs.get("duplicate_count") or 0) != rows - keys:
        problems.append(f"{client}_lnd_to_prs dropped {prs.get('duplicate_count')} duplicate(s); landing has {rows - keys}")
    if keys - inserted - updated < 0:
        problems.append(f"{client}_lnd_to_prs inserted {inserted} and updated {updated} of {keys} landed key(s)")
    not_one = warehouse(
        f"SELECT count(*) AS n FROM (SELECT l.source_system_identifier FROM "
        f"(SELECT DISTINCT {key} AS source_system_identifier FROM support_insights.lnd.client_{client}_cs_data "
        f"WHERE pipeline_run_id = {run_id}) l "
        f"LEFT JOIN support_insights.prs.client_{client}_cs_data p ON p.source_system_identifier = l.source_system_identifier "
        "AND p.active_flag = 'Y' GROUP BY l.source_system_identifier HAVING count(p.row_id) <> 1)")[0]["n"]
    if int(not_one):
        problems.append(f"{not_one} landed key(s) do not have exactly one active history version")
    return {"landed": rows, "duplicates": rows - keys, "inserted": inserted, "updated": updated,
            "unchanged": keys - inserted - updated}, problems


def ods_outcome(client: str, run_id: int, rules_run: int, changes: int, set_aside: int) -> tuple[dict, list[str]]:
    """This run's staged changes: REJECT-flagged rows stay out of ODS, every other row is in it."""
    stage = (f"support_insights.pre_ods.customer_support_stage s WHERE s.load_source = '{client.upper()}' "
             f"AND s.source_pipeline_run_id = {run_id}")
    staged = int(warehouse(f"SELECT count(*) AS n FROM {stage}")[0]["n"])
    flags = await_audit(
        "SELECT r.status, r.business_rule_key, count(*) AS flags "
        f"FROM {AUDIT}.aud_business_rules_run_log l LEFT JOIN {AUDIT}.aud_business_rules_results r "
        f"ON r.business_rule_run_id = l.business_rule_run_id WHERE l.task_run_id = {rules_run} GROUP BY 1, 2",
        bool, f"the rule results of {client}_rules (task run {rules_run})")
    by_status: dict[str, tuple[int, int]] = {}
    for row in flags:
        if row["status"]:
            keys, total = by_status.get(row["status"], (0, 0))
            by_status[row["status"]] = keys + 1, total + int(row["flags"])
    reject_list = ", ".join(f"'{row['business_rule_key']}'" for row in flags if row["status"] == "REJECT")
    rejected = f"CAST(s.row_id AS VARCHAR(40)) IN ({reject_list})" if reject_list else "1 = 0"
    same = " AND ".join(f"o.{c} IS NOT DISTINCT FROM s.{c}" for c in ODS_VALUES)
    in_ods = ("EXISTS (SELECT 1 FROM support_insights.ods.interactions o WHERE o.source_id = s.source_id "
              "AND o.source_system_identifier = s.source_system_identifier AND o.active_flag = 'Y' "
              f"AND (NOT {UNPROTECTED} OR ({same})))")
    outcome = warehouse(f"SELECT sum(CASE WHEN {rejected} THEN 1 ELSE 0 END) AS rejected, "
                    f"sum(CASE WHEN NOT {rejected} AND NOT {in_ods} THEN 1 ELSE 0 END) AS missing, "
                    f"sum(CASE WHEN {rejected} AND {in_ods} THEN 1 ELSE 0 END) AS leaked FROM {stage}")[0]
    reject_keys = int(outcome["rejected"] or 0)
    problems = []
    if staged + set_aside != changes:
        problems.append(f"the stage holds {staged} row(s) of run {run_id} and the append set aside {set_aside}; cdc holds {changes}")
    if reject_keys != by_status.get("REJECT", (0, 0))[0]:
        problems.append(f"{reject_keys} staged row(s) are rejected; the rules flagged {by_status.get('REJECT', (0, 0))[0]} key(s)")
    if int(outcome["missing"] or 0):
        problems.append(f"{outcome['missing']} accepted staged row(s) are not in ods.interactions")
    if int(outcome["leaked"] or 0):
        problems.append(f"{outcome['leaked']} rejected staged row(s) reached ods.interactions")
    # A key several rules flag counts once in *_keys; *_flags counts every rule that flagged it.
    return {"staged": staged, "load_rejects": set_aside, **{f"{s.lower()}_keys": k for s, (k, _) in by_status.items()},
            **{f"{s.lower()}_flags": f for s, (_, f) in by_status.items()}}, problems


def left_behind(client: str, run_id: int) -> int:
    """Changes that runs since the last successful one merged into the history and did not publish."""
    runs = cli("history", "--pipeline-code", CLIENTS[client], "--all", "--limit", "100")["entries"]
    last = max((r["pipeline_run_id"] for r in runs if r["status"] == "SUCCESS" and r["pipeline_run_id"] < run_id), default=0)
    return int(warehouse(f"SELECT count(*) AS n FROM support_insights.prs.client_{client}_cs_data WHERE active_flag = 'Y' "
                         f"AND pipeline_run_id > {last} AND pipeline_run_id < {run_id}")[0]["n"])


def reconcile(client: str, run_id: int) -> dict:
    """Landing -> history -> the changes since the last successful run -> stage -> ODS, for one client run."""
    tasks = tasks_of(CLIENTS[client], run_id)
    counts, problems = history_counts(client, run_id, tasks[f"{client}_lnd_to_prs"])
    counts["left_behind"] = left_behind(client, run_id)
    changes = int(warehouse(f"SELECT count(*) AS n FROM support_insights.cdc.client_{client}_cs_data WHERE pipeline_run_id = {run_id}")[0]["n"])
    if changes != counts["inserted"] + counts["updated"] + counts["left_behind"]:
        problems.append(f"cdc holds {changes} change(s); history inserted {counts['inserted']} and updated {counts['updated']}, "
                        f"and runs that did not succeed left {counts['left_behind']}")
    append = tasks[f"{client}_cdc_to_preods"]
    # The package creates the side table on the first rejected row.
    set_aside = 0
    if warehouse(f"SELECT table_name FROM {INFORMATION_SCHEMA}.tables "
             "WHERE lower(table_schema) = 'pre_ods' AND lower(table_name) = 'customer_support_stage__rejects'"):
        set_aside = int(warehouse("SELECT count(*) AS n FROM support_insights.pre_ods.customer_support_stage__rejects "
                              f"WHERE task_run_id={append['task_run_id']}")[0]["n"])
    if set_aside != (append["reject_count"] or 0):
        problems.append(f"{client}_cdc_to_preods recorded {append['reject_count']} rejects; its side table holds {set_aside}")
    outcome, more = ods_outcome(client, run_id, tasks[f"{client}_rules"]["task_run_id"], changes, set_aside)
    doubled = warehouse("SELECT count(*) AS n FROM (SELECT source_id, source_system_identifier FROM support_insights.ods.interactions "
                    "WHERE active_flag = 'Y' GROUP BY 1, 2 HAVING count(*) > 1)")[0]["n"]
    if int(doubled):
        more.append(f"ods.interactions: {doubled} key(s) have two active rows")
    if problems + more:
        raise CheckFailed(f"{CLIENTS[client]} run {run_id}: " + "; ".join(problems + more))
    return {"run": run_id, **counts, "changes": changes, **outcome}


def reconcile_delivery(client: str, delivered: datetime) -> dict:
    """Reconcile the run that read the delivery, or a later one when that replaced its landing."""
    pipeline, moment = CLIENTS[client], "end_date" if client == "gamma" else "start_date"
    for _ in range(5):
        run = await_run(pipeline, delivered)
        if run["status"] != "SUCCESS":
            raise CheckFailed(f"{pipeline} run {run['pipeline_run_id']} ended {run['status']}")
        try:
            return reconcile(client, run["pipeline_run_id"])
        except Replaced as error:
            replaced = error
            delivered = datetime.fromisoformat(run[moment]) + timedelta(microseconds=1)
    raise replaced


def check_reconcile(since: datetime) -> dict:
    """Check 2: a fresh batch of each client reconciles from landing through history to ODS."""
    del since
    for client in CLIENTS:
        generate(client)
    delivered = datetime.now(UTC)
    counts, problems = {}, []
    # Gamma first: its runs follow one another, and each replaces the landing of the one before.
    for client in ("gamma", "alpha", "beta"):
        try:
            found = reconcile_delivery(client, delivered)
        except CheckFailed as error:
            problems.append(str(error))
            continue
        counts |= {f"{client}_{name}": value for name, value in found.items()}
    if problems:
        raise CheckFailed("; ".join(problems))
    return counts


POISON = """
import json, os
from confluent_kafka import Producer
seen = {}
producer = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"]})
producer.produce("client-beta", b"<!DOCTYPE x><RECORD/>", partition=2,
                 callback=lambda error, message: seen.update(error=str(error) if error else None, offset=message.offset()))
producer.flush(30)
print(json.dumps(seen))
"""

PARTITION_HIGH = """
import json, os
from confluent_kafka import Consumer, TopicPartition
consumer = Consumer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"], "group.id": "s8f-check9-probe"})
try:
    low, high = consumer.get_watermark_offsets(TopicPartition("client-beta", 2), timeout=30)
    print(json.dumps({"low": low, "high": high}))
finally:
    consumer.close()
"""


def beta_items(run_id: int) -> list[dict]:
    return cli("items", "list", "--pipeline-code", CLIENTS["beta"], "--task-code", "beta_source_to_lnd",
               "--run-id", str(run_id))["records"]


def poison_partition() -> tuple[dict, int, dict]:
    """Put a refused record at partition 2's committed position, deliver a batch, return the failed run."""
    pipeline, task = CLIENTS["beta"], "beta_source_to_lnd"
    before = json.loads(cli("offset", "--pipeline-code", pipeline, "--task-code", task)["offset_value"])
    poison = generator_python(POISON)
    if poison.get("error") or poison.get("offset") != before.get("2"):
        raise CheckFailed(f"partition 2: the injected record went to {poison}; expected the committed position "
                          f"{before.get('2')} (the reset past it would skip an unread backlog)")
    for _ in range(5):
        generate("beta")
        if generator_python(PARTITION_HIGH)["high"] > poison["offset"] + 1:
            break
    else:
        raise CheckFailed(f"partition 2 received no valid records past injected offset {poison['offset']} after 5 batches")
    failed = await_run(pipeline, datetime.now(UTC))
    items = {i["key"]: i for i in beta_items(failed["pipeline_run_id"])}
    first = {key: item["status"] for key, item in items.items()}
    if failed["status"] != "FAILED" or first != {"0": "SUCCESS", "1": "SUCCESS", "2": "FAILED", "3": "SUCCESS"}:
        raise CheckFailed(f"{pipeline} run {failed['pipeline_run_id']} ended {failed['status']} with items {first}; "
                          "expected FAILED with only partition 2 failed")
    if "XML declarations are forbidden" not in (items["2"]["error"] or ""):
        raise CheckFailed(f"partition 2 failed with {items['2']['error']!r}; expected the XML declaration refusal")
    return before, poison["offset"], failed


def recovered_items(run_id: int, first: dict[str, dict]) -> dict[str, dict]:
    """After recovery, partition 2 ran again and the others kept their first rows and positions."""
    final = {i["key"]: i for i in beta_items(run_id)}
    shape = {key: (item["status"], item["number"]) for key, item in final.items()}
    if shape != {"0": ("SKIPPED", 1), "1": ("SKIPPED", 1), "2": ("SUCCESS", 2), "3": ("SKIPPED", 1)}:
        raise CheckFailed(f"the recovered attempt's items are {shape}; expected only partition 2 run again "
                          "and the others kept from the first attempt")
    kept = [key for key in ("0", "1", "3")
            if (final[key]["row_count"], final[key]["offset_position"]) != (first[key]["row_count"], first[key]["offset_position"])]
    if kept:
        raise CheckFailed(f"partitions {kept} changed rows or positions on recovery; expected them reused")
    return final


def check_partitions(since: datetime) -> dict:
    """Check 9 (Beta): one poisoned partition fails alone; recovery reads only that partition again."""
    del since
    pipeline, task = CLIENTS["beta"], "beta_source_to_lnd"
    before, poisoned, failed = poison_partition()
    run_id = failed["pipeline_run_id"]
    first = {i["key"]: i for i in beta_items(run_id)}
    cli("mark", "--pipeline-code", pipeline, "--task-code", task, "--run-id", str(run_id),
        "--offset", json.dumps({"2": poisoned + 1}), "--reason", "S8.F check 9: skip the injected record")
    cli("run", "--pipeline-code", pipeline, "--run-id", str(run_id), "--recover", "--request-key",
        f"s8f-check9-{run_id}", "--reason", "S8.F check 9: recover after the reset")
    run = await_end(pipeline, run_id)
    if run["status"] != "SUCCESS":
        raise CheckFailed(f"{pipeline} run {run_id} ended {run['status']} after the reset and recovery")
    final = recovered_items(run_id, first)
    after = json.loads(cli("offset", "--pipeline-code", pipeline, "--task-code", task)["offset_value"])
    landing = warehouse(f"SELECT item_key, count(*) AS n, count(DISTINCT source_offset) AS offsets, "
                    f"min(CASE WHEN source_partition = 2 THEN source_offset END) AS first_offset "
                    f"FROM support_insights.lnd.client_beta_cs_data WHERE pipeline_run_id = {run_id} GROUP BY item_key")
    problems = [f"landing item {row['item_key']!r}: {row['n']} row(s), {row['offsets']} distinct offset(s); "
                f"expected {final.get(row['item_key'], {}).get('row_count')} distinct"
                for row in landing
                if row["item_key"] not in final or int(row["n"]) != int(row["offsets"])
                or int(row["n"]) != final[row["item_key"]]["row_count"]]
    second = next((row for row in landing if row["item_key"] == "2"), None)
    if second is None or int(second["first_offset"]) != poisoned + 1:
        problems.append(f"partition 2 landed from {second and second['first_offset']}; expected {poisoned + 1}, past the injected record")
    problems += [f"partition {key}: committed {position}; the run reached {final[key]['offset_position']} from {before.get(key)}"
                 for key, position in after.items() if position != final[key]["offset_position"]]
    if problems:
        raise CheckFailed("; ".join(problems))
    return {"run": run_id, "poisoned_offset": poisoned, "partitions_read_again": 1,
            **{f"partition_{row['item_key']}_rows": int(row["n"]) for row in landing}}


OBJECTS = """
import json, os, boto3
s3 = boto3.client("s3", endpoint_url=f"http://{os.environ['MINIO_HOST']}:{os.environ['MINIO_PORT']}",
                  aws_access_key_id=os.environ["MINIO_USER"], aws_secret_access_key=os.environ["MINIO_PASSWORD"])
found = {}
for page in s3.get_paginator("list_objects_v2").paginate(Bucket=os.environ["MINIO_CLIENT_GAMMA_STORAGE_BUCKET"]):
    for item in page.get("Contents", []):
        found[item["Key"]] = {"etag": item["ETag"].strip('"'), "size": item["Size"]}
print(json.dumps(found))
"""


def new_signals(before: dict) -> tuple[dict, list[dict], datetime]:
    """Deliver Gamma objects and wait for their signal rows; return them and the delivery time."""
    delivered = datetime.now(UTC)
    generate("gamma")
    objects = {key: value for key, value in generator_python(OBJECTS).items() if key not in before}
    if not objects:
        raise CheckFailed("the Gamma generator uploaded no new object")
    names = ", ".join(f"'{key}'" for key in objects)
    deadline = time.monotonic() + 10 * 60
    while len(signals := warehouse("SELECT event_key, object_key, etag, size, event_time FROM support_insights.lnd.gamma_object_events "
                               f"WHERE object_key IN ({names})")) < len(objects):
        if time.monotonic() > deadline:
            raise CheckFailed(f"{len(signals)} signal row(s) for {len(objects)} new object(s) after 10 minutes")
        time.sleep(10)
    problems = []
    for key, value in objects.items():
        rows = [row for row in signals if row["object_key"] == key]
        if len(rows) != 1 or rows[0]["etag"].strip('"') != value["etag"] or int(rows[0]["size"]) != value["size"]:
            problems.append(f"{key}: signal rows {rows}; expected one with ETag {value['etag']} and size {value['size']}")
    if problems:
        raise CheckFailed("; ".join(problems))
    return objects, signals, delivered


# The webhook's own writer lands the repeated signal, as MinIO's redelivery would.
REPLAY = """
import json
from datetime import datetime
import gamma_webhook
row = json.loads(%r)
row[4] = datetime.fromisoformat(row[4])
landing = gamma_webhook.Landing()
try:
    landing.add(row)
finally:
    landing.close()
print(1)
"""


def check_events(since: datetime) -> dict:
    """Check 9 (Gamma): a new object signals once; a repeated signal is consumed and loaded once."""
    del since
    objects, signals, delivered = new_signals(generator_python(OBJECTS))
    # The webhook can record a signal and stop before its receipt; MinIO then delivers it again.
    repeated = signals[0]
    if WAREHOUSE == "trino_iceberg":
        warehouse("INSERT INTO support_insights.lnd.gamma_object_events SELECT event_key, object_key, etag, size, event_time "
                  f"FROM support_insights.lnd.gamma_object_events WHERE object_key = '{repeated['object_key']}'")
    else:
        generator_python(REPLAY % json.dumps([repeated[c] for c in ("event_key", "object_key", "etag", "size", "event_time")]))
    keys = ", ".join("'" + row["event_key"].replace("'", "''") + "'" for row in signals)
    consumed = await_audit(
        f"SELECT event_key, count(*) AS n FROM {AUDIT}.aud_event_keys "
        f"WHERE event_key IN ({keys}) GROUP BY event_key",
        lambda rows: len(rows) == len(signals), f"the {len(signals)} new Gamma event key(s) consumed")
    problems = [f"event key {row['event_key']} consumed {row['n']} times" for row in consumed if int(row["n"]) != 1]
    # The keys commit when the wait succeeds; the same run lands the objects afterwards.
    run = await_run(CLIENTS["gamma"], delivered)
    if run["status"] != "SUCCESS":
        problems.append(f"{CLIENTS['gamma']} run {run['pipeline_run_id']} that consumed the objects ended {run['status']}")
    names = ", ".join(f"'{key}'" for key in objects)
    loads = {row["source_object"]: row for row in warehouse(
        "SELECT source_object, source_etag, count(*) AS n, count(DISTINCT source_row) AS distinct_rows "
        f"FROM support_insights.lnd.client_gamma_cs_data WHERE source_object IN ({names}) GROUP BY 1, 2")}
    # Landing holds only the latest Gamma batch: an object a run consumed before it was replaced is
    # proven by its single consumed key alone.
    if not loads:
        problems.append("no new Gamma object is in landing; expected the latest consuming run's objects")
    for key, row in loads.items():
        if row["source_etag"].strip('"') != objects[key]["etag"] or int(row["n"]) != int(row["distinct_rows"]):
            problems.append(f"{key}: landing {row}; expected each of its rows once, with ETag {objects[key]['etag']}")
    if problems:
        raise CheckFailed("; ".join(problems))
    return {"new_objects": len(objects), "repeated_signals": 1, "consumed_keys": len(consumed),
            "objects_in_landing": len(loads), "landed_rows": sum(int(row["n"]) for row in loads.values())}


def quiet(clients: int, dm: int) -> None:
    """Wait until no client schedule (every 15 minutes) fires within ``clients`` minutes and no
    SI_DM schedule (every 6 hours) within ``dm``, then until the runs a passed schedule started end."""
    now = datetime.now(UTC)
    clock = now.hour * 60 + now.minute + now.second / 60
    wait = max(left if (left := period - clock % period) < need else 0 for period, need in ((15, clients), (360, dm)))
    if wait:
        time.sleep(wait * 60 + 60)
    for pipeline in (CLIENTS["alpha"], CLIENTS["beta"], "SI_DM"):
        for run in cli("history", "--pipeline-code", pipeline, "--all", "--limit", "5")["entries"]:
            if not run["end_date"]:
                await_end(pipeline, run["pipeline_run_id"])


def start_run(pipeline: str, key: str, reason: str) -> int:
    return int(cli("run", "--pipeline-code", pipeline, "--init-only", "--run-key", key, "--reason", reason)["run"]["pipeline_run_id"])


def attempts(pipeline: str, run_id: int, task: str) -> list[dict]:
    return tasks_of(pipeline, run_id)[task].get("attempts") or []


def signal(attempt: dict, *names: str) -> None:
    """Send each signal to the attempt's process in turn, a fifth of a second apart."""
    script = "; sleep 0.2; ".join(f"kill -{name} {attempt['pid']}" for name in names)
    done = run_in(attempt["host"], ["sh", "-c", script])
    if done.returncode:
        raise CheckFailed(f"{script} on {attempt['host']}: {done.stderr.strip()[-200:]}; "
                          "the attempt's process ended before it could be signalled")


def hold(pipeline: str, run_id: int, task: str, admitted: bool = False, minutes: int = 30) -> dict:
    """Stop (SIGSTOP) ``task``'s process while its attempt runs; with ``admitted``, once its window is frozen.

    The agent keeps renewing the attempt's lease, so the attempt stays RUNNING and holds its place.
    Until its window is frozen the process only runs in short steps: DuckDB ends a merge between two
    looks at a running one. An attempt is held once a look after the stop still finds it RUNNING.
    """
    deadline = time.monotonic() + minutes * 60
    stopped = None
    while time.monotonic() < deadline:
        summary = tasks_of(pipeline, run_id, api_status(pipeline, run_id)).get(task, {})
        live = [a for a in summary.get("attempts") or [] if a["status"] == "RUNNING" and a["pid"]]
        if live and live[-1]["attempt_id"] == stopped:
            if not admitted or summary.get("watermark_to"):
                return live[-1]
            signal(live[-1], "CONT", "STOP")
        elif live:
            signal(live[-1], "STOP")
            stopped = live[-1]["attempt_id"]
        elif summary.get("status") in ("SUCCESS", "SKIPPED", *ENDED_BADLY):
            raise CheckFailed(f"{pipeline} run {run_id}: {task} ended {summary['status']} before it could be held")
        else:
            time.sleep(0.1)
    raise CheckFailed(f"{pipeline} run {run_id}: {task} did not start within {minutes} minutes")


def reach(attempt: dict, line: str) -> None:
    """Let a held process run, a twentieth of a second at a time, until its log holds ``line``.

    The process writes to a pipe; the log is the copy its agent keeps until the attempt ends.
    """
    pid, log = attempt["pid"], f"/tmp/etl-craft-agent-{attempt['attempt_id']}-*/output"
    done = run_in(attempt["host"], ["sh", "-c", f"until grep -q '{line}' {log}; do "
                                    f"kill -CONT {pid} && sleep 0.05 && kill -STOP {pid} || exit 1; done"])
    if done.returncode:
        raise CheckFailed(f"attempt {attempt['attempt_id']} on {attempt['host']} ended before its log held "
                          f"{line!r}: {done.stderr.strip()[-200:]}")


def lost_then_success(pipeline: str, run_id: int, task: str) -> list[str]:
    statuses = [a["status"] for a in attempts(pipeline, run_id, task)]
    if "LOST" not in statuses or statuses[-1] != "SUCCESS":
        raise CheckFailed(f"{pipeline} run {run_id} {task} attempts {statuses}; expected the killed one LOST "
                          "and a retry SUCCESS")
    return statuses


MAIL = """
import json, urllib.request
print(json.dumps(json.load(urllib.request.urlopen("http://mailpit:8025/api/v1/messages?limit=50"))["messages"]))
"""


def await_alert(subject: str, since: datetime, minutes: int = 10) -> dict:
    deadline = time.monotonic() + minutes * 60
    while time.monotonic() < deadline:
        for message in generator_python(MAIL):
            if subject in message["Subject"] and datetime.fromisoformat(message["Created"]) >= since:
                return message
        time.sleep(10)
    raise CheckFailed(f"no Mailpit message with {subject!r} since {since:%H:%M:%SZ} within {minutes} minutes")


def dm_run(key: str, reason: str) -> tuple[int, dict]:
    run_id = start_run("SI_DM", key, reason)
    run = await_end("SI_DM", run_id)
    if run["status"] != "SUCCESS":
        raise CheckFailed(f"SI_DM run {run_id} ended {run['status']}")
    return run_id, tasks_of("SI_DM", run_id)["ods_to_dm"]


def dm_matches(where: str) -> tuple[int, int]:
    """ODS interactions matching ``where``: how many, and how many have one active DM row with their values."""
    same = " AND ".join(f"d.{c} IS NOT DISTINCT FROM o.{c}" for c in ODS_VALUES)
    row = warehouse(
        "SELECT count(*) AS keys, coalesce(sum(CASE WHEN n = 1 AND same = 1 THEN 1 ELSE 0 END), 0) AS once FROM ("
        f"SELECT count(d.source_id) AS n, max(CASE WHEN {same} THEN 1 ELSE 0 END) AS same "
        "FROM support_insights.ods.interactions o LEFT JOIN support_insights.dm.customer_support_fact d "
        "ON d.source_id = o.source_id AND d.source_system_identifier = o.source_system_identifier "
        f"AND d.active_flag = 'Y' WHERE {where} GROUP BY o.source_id, o.source_system_identifier)")[0]
    return int(row["keys"]), int(row["once"])


def dm_doubled() -> int:
    return int(warehouse("SELECT count(*) AS n FROM (SELECT source_id, source_system_identifier "
                     "FROM support_insights.dm.customer_support_fact WHERE active_flag = 'Y' GROUP BY 1, 2 HAVING count(*) > 1)")[0]["n"])


def fail_alpha(before: int) -> tuple[int, dict]:
    """Deliver an Alpha batch, stop MongoDB and run Alpha: the run fails and its alert reaches Mailpit."""
    pipeline = CLIENTS["alpha"]
    generate("alpha")
    stopped = datetime.now(UTC)
    set_service("mongodb", False)
    try:
        run_id = start_run(pipeline, f"s8f-check4-{stopped:%Y%m%dT%H%M%SZ}", "S8.F check 4: MongoDB is stopped")
        failed = await_end(pipeline, run_id)
        alert = await_alert(f"{pipeline}: FAILURE · run {run_id}", stopped) if failed["status"] == "FAILED" else {}
    finally:
        set_service("mongodb", True)
    if failed["status"] != "FAILED":
        raise CheckFailed(f"{pipeline} run {run_id} ended {failed['status']} with MongoDB stopped; expected FAILED")
    offset = int(cli("offset", "--pipeline-code", pipeline, "--task-code", "alpha_source_to_lnd")["offset_value"])
    if offset != before:
        raise CheckFailed(f"alpha_source_to_lnd moved its offset to {offset} in a failed run; expected {before}")
    return run_id, alert


def check_recovery(since: datetime) -> dict:
    """Check 4: Alpha fails while MongoDB is stopped and alerts; recovering it, with its agent killed
    mid-merge, loads every row once, and SI_DM's next window takes the repaired run's rows."""
    del since
    pipeline = CLIENTS["alpha"]
    quiet(clients=10, dm=20)
    before = int(cli("offset", "--pipeline-code", pipeline, "--task-code", "alpha_source_to_lnd")["offset_value"])
    run_id, alert = fail_alpha(before)
    # A window closes past the failed run before it is repaired: run IDs are provenance, not the cursor.
    _, passed = dm_run(f"s8f-check4-before-{run_id}", "S8.F check 4: a window before the repair")
    cli("run", "--pipeline-code", pipeline, "--run-id", str(run_id), "--recover", "--request-key",
        f"s8f-check4-{run_id}", "--reason", "S8.F check 4: recover once MongoDB is back")
    held = hold(pipeline, run_id, "alpha_lnd_to_prs")
    reach(held, "merge closed and new versions")
    kill_host(held["host"])
    run = await_end(pipeline, run_id)
    if run["status"] != "SUCCESS":
        raise CheckFailed(f"{pipeline} run {run_id} ended {run['status']} after recovery")
    statuses = lost_then_success(pipeline, run_id, "alpha_lnd_to_prs")
    counts = reconcile("alpha", run_id)
    after = int(cli("offset", "--pipeline-code", pipeline, "--task-code", "alpha_source_to_lnd")["offset_value"])
    # Every new or updated document takes the next serial number, so the batch is the serial range.
    if counts["landed"] != after - before:
        raise CheckFailed(f"run {run_id} landed {counts['landed']} row(s) for serials {before + 1}..{after}; "
                          f"expected {after - before}, none lost or doubled")
    _, window = dm_run(f"s8f-check4-after-{run_id}", "S8.F check 4: the window after the repair")
    low, high = window["watermark_from"], window["watermark_to"]
    keys, once = dm_matches(f"o.source_pipeline_run_id = {run_id}")
    outside = int(warehouse(f"SELECT count(*) AS n FROM support_insights.ods.interactions WHERE source_pipeline_run_id = {run_id} "
                        f"AND NOT (update_date >= {at(low)} AND update_date < {at(high)})")[0]["n"])
    if low != passed["watermark_to"] or not keys or once != keys or outside:
        raise CheckFailed(f"repaired run {run_id}: {keys} ODS key(s), {once} once in the DM, {outside} stamped "
                          f"outside the window [{low}, {high}) that follows [{passed['watermark_from']}, "
                          f"{passed['watermark_to']}); expected every key once, inside the next window")
    return {"run": run_id, "alert": alert["Subject"], "lnd_to_prs_attempts": len(statuses), **counts,
            "repaired_keys_in_next_window": keys}


def hold_alpha_merge() -> tuple[int, dict, int]:
    """Start Alpha and hold its first warehouse merge open; run Beta to the end meanwhile."""
    stamp = f"{datetime.now(UTC):%Y%m%dT%H%M%SZ}"
    generate("alpha")
    alpha = start_run(CLIENTS["alpha"], f"s8f-check8-{stamp}", "S8.F check 8: Alpha's merge is held open")
    held = hold(CLIENTS["alpha"], alpha, "alpha_lnd_to_prs")
    try:
        generate("beta")
        beta = start_run(CLIENTS["beta"], f"s8f-check8-{stamp}", "S8.F check 8: Beta finishes while Alpha is held")
        # Beta takes a minute or two, and over five on Databricks' smallest warehouse. Trino abandons
        # a query whose client stops polling for long.
        if await_end(CLIENTS["beta"], beta, minutes=15)["status"] != "SUCCESS":
            raise CheckFailed(f"{CLIENTS['beta']} run {beta} did not end SUCCESS")
    except BaseException:
        signal(held, "CONT")
        raise
    return alpha, held, beta


def check_window(since: datetime) -> dict:
    """Check 8: SI_DM's window stops at a running source attempt; a retried DM keeps its window;
    an empty window advances; agent slots and Beta's memory stay within budget."""
    del since
    quiet(clients=5, dm=30)
    alpha, held, beta = hold_alpha_merge()
    try:
        dm1, first = dm_run(f"s8f-check8-first-{alpha}", "S8.F check 8: admitted while Alpha is held")
        excluded, taken = dm_matches(f"o.update_date >= {at(first['watermark_to'])} AND o.source_pipeline_run_id = {beta}")
    finally:
        signal(held, "CONT")
    problems = []
    if datetime.fromisoformat(first["watermark_to"]) != datetime.fromisoformat(held["started_at"]):
        problems.append(f"SI_DM run {dm1} froze high {first['watermark_to']}; expected the held Alpha attempt's "
                        f"start {held['started_at']}")
    if not excluded or taken:
        problems.append(f"Beta run {beta}: {excluded} ODS key(s) written after the held start, {taken} already in "
                        "the DM; expected some, none taken by the first window")
    if await_end(CLIENTS["alpha"], alpha)["status"] != "SUCCESS":
        problems.append(f"{CLIENTS['alpha']} run {alpha} did not end SUCCESS once released")
    # The retried DM: kill its agent once the window is frozen; the retry keeps that window.
    dm2 = start_run("SI_DM", f"s8f-check8-second-{alpha}", "S8.F check 8: the next window, retried")
    killed = hold("SI_DM", dm2, "ods_to_dm", admitted=True)
    kill_host(killed["host"])
    if await_end("SI_DM", dm2)["status"] != "SUCCESS":
        raise CheckFailed("; ".join([*problems, f"SI_DM run {dm2} did not end SUCCESS after its agent was killed"]))
    second = tasks_of("SI_DM", dm2)["ods_to_dm"]
    statuses = lost_then_success("SI_DM", dm2, "ods_to_dm")
    frozen = [datetime.fromisoformat(v) for v in (second["watermark_from"], second["watermark_to"])]
    if frozen != [datetime.fromisoformat(first["watermark_to"]), datetime.fromisoformat(killed["started_at"])]:
        problems.append(f"SI_DM run {dm2} read [{second['watermark_from']}, {second['watermark_to']}); expected "
                        f"[{first['watermark_to']}, {killed['started_at']}), the killed attempt's frozen window")
    gamma_waiting = [r for r in cli("history", "--pipeline-code", CLIENTS["gamma"], "--all", "--limit", "5")["entries"]
                     if not r["end_date"] and datetime.fromisoformat(r["start_date"]) < frozen[1]]
    if not gamma_waiting:
        problems.append("no Gamma run was waiting while SI_DM ran; expected one, not holding the window")
    keys, once = dm_matches(f"o.update_date >= {at(second['watermark_from'])} AND o.update_date < {at(second['watermark_to'])}")
    alpha_keys = dm_matches(f"o.source_pipeline_run_id = {alpha}")
    if not keys or once != keys or not alpha_keys[0] or alpha_keys[1] != alpha_keys[0]:
        problems.append(f"window of SI_DM run {dm2}: {once} of {keys} ODS key(s), {alpha_keys[1]} of Alpha's "
                        f"{alpha_keys[0]}, have one active DM row with their values; expected all")
    if doubled := dm_doubled():
        problems.append(f"dm.customer_support_fact: {doubled} key(s) have two active versions")
    dm3, empty = dm_run(f"s8f-check8-empty-{alpha}", "S8.F check 8: an empty window")
    cursor = cli("offset", "--pipeline-code", "SI_DM", "--task-code", "ods_to_dm")["offset_value"]
    if empty["source_count"] or empty["watermark_from"] != second["watermark_to"] \
            or datetime.fromisoformat(cursor) != datetime.fromisoformat(empty["watermark_to"]):
        problems.append(f"SI_DM run {dm3} read {empty['source_count']} row(s) in [{empty['watermark_from']}, "
                        f"{empty['watermark_to']}) and left the cursor at {cursor}; expected an empty window that advances")
    budget, more = capacity(beta)
    if problems + more:
        raise CheckFailed("; ".join(problems + more))
    return {"held_alpha_run": alpha, "beta_keys_left_for_next_window": excluded, "next_window_keys": keys,
            "alpha_keys": alpha_keys[0], "dm_attempts": len(statuses), "waiting_gamma_runs": len(gamma_waiting),
            **budget}


def capacity(beta: int) -> tuple[dict, list[str]]:
    """Slots by pool, the memory peak of the agent that ran Beta's fan-out, and the stack's memory."""
    agents = cli("agents")["agents"]
    slots = {pool: sum(a["resources"]["ceilings"][kind] or 0 for a in agents if a["pool"] == pool and a["status"] == "ACTIVE")
             for pool, kind in (("ingestion", "python_slots"), ("warehouse", "warehouse_slots"))}
    host = attempts(CLIENTS["beta"], beta, "beta_source_to_lnd")[-1]["host"]
    peak = memory_peak(host)
    used = stack_mib()
    problems = []
    expected = SLOTS[RUNTIME]
    if slots != expected:
        problems.append(f"agent slots {slots}; expected {expected['ingestion']} ingestion and {expected['warehouse']} warehouse")
    # DuckDB runs inside each task's process, and the clouds' drivers are large: with those of Trino and
    # PostgreSQL this agent peaks at 150 to 190 MiB, with Snowflake's at 250 and Databricks' at 320.
    budget = 256 if WAREHOUSE in ("trino_iceberg", "postgres") else 384
    if peak >= budget * 2**20:
        problems.append(f"{host} peaked at {peak} bytes running Beta (max_parallel=2, max_items=4); expected under {budget} MiB")
    if used > 13 * 1024:
        problems.append(f"the stack uses {used} MiB; expected about 13 GB or less")
    return {**{f"{pool}_slots": n for pool, n in slots.items()}, "beta_agent_peak_bytes": peak, "stack_mib": used}, problems


def check_outage(since: datetime) -> dict:
    """Check 10: the warehouse is away for two minutes, longer than a lease, while Alpha merges. Nobody steps
    in, and the mart still gets each of Alpha's rows once. SI_DM runs too and opens its window meanwhile: the
    window stops at the writer that is not yet confirmed stopped, and SI_DM's log names it."""
    del since
    pipeline, task, stamp = CLIENTS["alpha"], "alpha_lnd_to_prs", f"{datetime.now(UTC):%Y%m%dT%H%M%SZ}"
    reason = "S8.F check 10: the warehouse goes away"
    offset = ("offset", "--pipeline-code", pipeline, "--task-code", "alpha_source_to_lnd")
    quiet(clients=13, dm=45)
    # An attempt that an earlier outage ended keeps its lock until the next one confirms that it stopped.
    dm_run(f"s8f-check10-before-{stamp}", reason)
    before = int(cli(*offset)["offset_value"])
    generate("alpha")
    alpha = start_run(pipeline, f"s8f-check10-{stamp}", reason)
    held = [hold(pipeline, alpha, task)]

    def bounds() -> str | None:
        return tasks_of("SI_DM", dm, api_status("SI_DM", dm))["ods_to_dm"].get("watermark_to")

    try:
        # No run starts without its warehouse, so SI_DM's starts first; its process stops before it opens its window.
        for turn in range(1, 6):
            dm = start_run("SI_DM", f"s8f-check10-{turn}-{stamp}", reason)
            held.append(hold("SI_DM", dm, "ods_to_dm"))
            time.sleep(2)  # A window it asked for just before the stop is there by then.
            if not bounds():
                break
            signal(held.pop(), "CONT")
            await_end("SI_DM", dm)
        else:
            raise CheckFailed("SI_DM opened its window before its process could be stopped, five times")
        set_warehouse(False)
        signal(held.pop(0), "CONT")
        time.sleep(120)
        # A driver may also just wait for its warehouse: then the writer still runs.
        ended = [a["attempt_id"] for a in attempts(pipeline, alpha, task) if a["status"] in ENDED_BADLY]
        signal(held.pop(), "CONT")
        deadline = time.monotonic() + 300
        while not bounds() and time.monotonic() < deadline:
            time.sleep(1)
    finally:
        set_warehouse(True)
        for attempt in held:
            signal(attempt, "CONT")
    problems = []
    status = await_end("SI_DM", dm)["status"]
    logs = [subprocess.run([*shlex.split(os.environ["ETL_CRAFT_CLI"]), "logs", "--attempt-id", str(a["attempt_id"])],
                           capture_output=True, text=True).stdout for a in attempts("SI_DM", dm, "ods_to_dm")]
    named = {int(a) for a in re.findall(r"held back by ended source attempt (\d+)", "".join(logs))}
    # Alpha's own run loads the batch if it rode the outage out, and otherwise its next scheduled one.
    run = await_end(pipeline, alpha)
    first, tries = run["status"], attempts(pipeline, alpha, task)
    writers = {a["attempt_id"] for a in tries if a["status"] in ENDED_BADLY}
    if status != "SUCCESS" or (ended and not named) or not named.issubset(writers):
        problems.append(f"SI_DM run {dm} ended {status} and named {sorted(named) or 'no attempt'} as holding its window; "
                        f"expected SUCCESS, and one of {ended} if any")
    for _ in range(2):
        if run["status"] != "SUCCESS":
            run = await_run(pipeline, datetime.fromisoformat(run["end_date"]))
    if run["status"] != "SUCCESS":
        raise CheckFailed("; ".join([*problems, f"{pipeline} run {run['pipeline_run_id']} ended {run['status']}; "
                                     "expected the warehouse's return to be enough"]))
    loaded = run["pipeline_run_id"]
    counts = reconcile("alpha", loaded)
    expected = int(cli(*offset)["offset_value"]) - before
    if counts["landed"] != expected:
        problems.append(f"{pipeline} run {loaded} landed {counts['landed']} row(s) of {expected}; expected all")
    dm_run(f"s8f-check10-after-{stamp}", reason)
    keys, once = dm_matches(f"o.source_pipeline_run_id = {loaded}")
    if not keys or once != keys:
        problems.append(f"{once} of the {keys} ODS key(s) of run {loaded} have one active DM row with their values; expected all")
    loose = [a["attempt_id"] for a in attempts(pipeline, alpha, task) if a["status"] in ENDED_BADLY
             and not (a["process_evidence_kind"] and a["query_evidence_kind"])]
    if loose:
        problems.append(f"attempts {loose} of {pipeline} run {alpha} are not confirmed stopped, process and queries")
    if problems:
        raise CheckFailed("; ".join(problems))
    return {"run": alpha, "ended": first, "tries": len(tries), "loaded_by_run": loaded, **counts, "dm_keys": keys,
            "window_held_by": len(named)}


def check_next_run(since: datetime) -> dict:
    """Check 4, with the next run instead of a recovery: Alpha's run is stopped right after its history merge.
    The next one reads the same documents, finds them merged already, and still takes every one to ODS."""
    del since
    pipeline, stamp = CLIENTS["alpha"], f"{datetime.now(UTC):%Y%m%dT%H%M%SZ}"
    reason = "S8.F check 4: a run that ends after its history merge"
    quiet(clients=13, dm=0)
    generate("alpha")
    stopped = start_run(pipeline, f"s8f-check4-stopped-{stamp}", reason)
    hold(pipeline, stopped, "alpha_prs_to_cdc")
    cli("stop", "--pipeline-code", pipeline, "--run-id", str(stopped), "--reason", reason)
    ended = await_end(pipeline, stopped)["status"]
    merge = tasks_of(pipeline, stopped)["alpha_lnd_to_prs"]
    merged = (merge["insert_count"] or 0) + (merge["update_count"] or 0)
    run_id = start_run(pipeline, f"s8f-check4-next-{stamp}", reason)
    if (status := await_end(pipeline, run_id)["status"]) != "SUCCESS":
        raise CheckFailed(f"{pipeline} run {run_id} ended {status} after run {stopped} was stopped")
    counts = reconcile("alpha", run_id)
    if ended not in ENDED_BADLY or not merged or counts["left_behind"] != merged or counts["inserted"] + counts["updated"]:
        raise CheckFailed(f"{pipeline} run {stopped} ended {ended} after it merged {merged} key(s); run {run_id} merged "
                          f"{counts['inserted'] + counts['updated']} and found {counts['left_behind']} that were left behind; "
                          "expected a stopped run, and all its keys left to the next one")
    return {"stopped_run": stopped, **counts}


CHECKS: dict[str, Callable[[datetime], dict]] = {
    "s8f-runs": check_runs,
    "s8f-incremental": check_incremental,
    "s8f-reconcile": check_reconcile,
    "s8f-views": check_views,
    "s8f-catalog": check_catalog,
    "s8f-partitions": check_partitions,
    "s8f-events": check_events,
    "s8f-recovery": check_recovery,
    "s8f-next-run": check_next_run,
    "s8f-window": check_window,
    # DuckDB is a file inside each task's process: it cannot go away.
    **({} if WAREHOUSE == "duckdb" else {"s8f-outage": check_outage}),
}


PROD_CHECKS = ("s8f-runs", "s8f-views")
# This reads the audit tables inside the warehouse: ci/warehouse-run.sh runs it last on Databricks,
# once the Engine DB is on its Lakebase.
AUDIT_CHECKS = {"s8f-views"}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("results", type=Path)
    parser.add_argument("--since", required=True, type=datetime.fromisoformat)
    parser.add_argument("--target", choices=("prod", "disposable"), default="prod")
    parser.add_argument("--check", action="append", choices=sorted(CHECKS))
    parser.add_argument("--audit", choices=("only", "skip"))
    args = parser.parse_args()
    checks = args.check or (PROD_CHECKS if args.target == "prod" else list(CHECKS))
    if args.audit:
        checks = [name for name in checks if (name in AUDIT_CHECKS) == (args.audit == "only")]
    refused = [name for name in checks if name not in PROD_CHECKS]
    if args.target == "prod" and refused:
        parser.error(
            f"PROD acceptance refuses {', '.join(refused)}; expected read-only checks "
            f"{', '.join(PROD_CHECKS)}; run fault and write checks on a disposable deployment"
        )
    folder = args.results / "checks"
    folder.mkdir(parents=True, exist_ok=True)
    failed = 0
    for name in checks:
        try:
            result = {"outcome": "passed", "counts": CHECKS[name](args.since)}
        except CheckFailed as error:
            result, failed = {"outcome": "failed", "counts": {"failures": 1}, "reason": str(error)}, failed + 1
        (folder / f"{name}.json").write_text(json.dumps(result, indent=2) + "\n")
        print(f"{name}: {result['outcome']}" + (f" - {result.get('reason')}" if result["outcome"] != "passed" else ""))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
