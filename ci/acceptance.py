"""S8.F acceptance checks against the running demo. Each writes RESULTS/checks/<id>.json.

    acceptance.py RESULTS --since ISO_UTC [--check ID ...]

``--since`` is when the acceptance run started: runs before it are not judged. The command line
is ``ETL_CRAFT_CLI`` (as in await_run.py); Trino is reached through ``kubectl exec``. A check
that fails records outcome ``failed`` with its reason, and the command exits 1 after all ran.
"""

import argparse
import json
import os
import shlex
import socket
import subprocess
import sys
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).parents[1]
CLIENTS = {"alpha": "SI_CLIENT_ALPHA", "beta": "SI_CLIENT_BETA", "gamma": "SI_CLIENT_GAMMA"}
ENDED_BADLY = {"FAILED", "CANCELLED", "LOST"}


class CheckFailed(Exception):
    """A check found the demo different from what it expects; the message says how."""


def cli(*args: str) -> dict:
    command = [*shlex.split(os.environ.get("ETL_CRAFT_CLI", "etl-craft")), *args, "--format", "json"]
    done = subprocess.run(command, capture_output=True, text=True)
    if done.returncode:
        raise CheckFailed(f"etl-craft {' '.join(args)} exited {done.returncode}: {done.stderr.strip()[-400:]}")
    return json.loads(done.stdout)


def trino(sql: str) -> list[dict]:
    done = subprocess.run(
        ["kubectl", "exec", "deploy/trino", "--", "trino", "--output-format=JSON", "--execute", sql],
        capture_output=True, text=True,
    )
    if done.returncode:
        raise CheckFailed(f"Trino refused {sql!r}: {done.stderr.strip()[-400:]}")
    return [json.loads(line) for line in done.stdout.splitlines() if line.strip()]


def runs_since(pipeline: str, since: datetime) -> list[dict]:
    entries = cli("history", "--pipeline-code", pipeline, "--all", "--limit", "100")["entries"]
    return [run for run in entries if datetime.fromisoformat(run["start_date"]) >= since]


def await_run(pipeline: str, since: datetime, minutes: int = 60) -> dict:
    """The run that reads a delivery made at ``since``, once it has ended.

    A scheduled client's is the first run started after it; Gamma always has a run waiting, so
    its is the first run that ended after it.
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
        subprocess.run(["kubectl", "exec", "deploy/generator", "--", "python",
                        f"generators/client_{client}_data_generator.py", "1000"], check=True, capture_output=True)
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
        doubled = trino(
            f"SELECT count(*) AS keys FROM (SELECT source_system_identifier FROM warehouse.prs.client_{client}_cs_data "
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
    rows = {r["source_name"]: int(r["n"]) for r in trino(
        "SELECT source_name, count(*) AS n FROM warehouse.vw.customer_support_fact_view GROUP BY 1")}
    metrics = int(trino("SELECT count(*) AS n FROM warehouse.vw.data_metrics_view")[0]["n"])
    missing = [name for name in ("CLIENT_ALPHA", "CLIENT_BETA", "CLIENT_GAMMA") if not rows.get(name)]
    if missing or not metrics:
        raise CheckFailed(f"views: no fact rows for {missing or 'none'}; {metrics} metrics row(s)")
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    forward = subprocess.Popen(["kubectl", "port-forward", "service/trino", f"{port}:8080", "--address", "127.0.0.1"],
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        time.sleep(3)
        image = f"support-insights-generator:{(ROOT / 'ci/PACKAGE_COMMIT').read_text().strip()}"
        done = subprocess.run(
            ["docker", "run", "--rm", "--network", "host", "--entrypoint", "python",
             "-e", "SI_TRINO_HOST=127.0.0.1", "-e", f"SI_TRINO_PORT={port}",
             "-v", f"{ROOT / 'tests'}:/app/tests:ro", "-v", f"{ROOT / 'project'}:/app/project:ro",
             image, "-m", "unittest", "discover", "-v", "-s", "tests", "-p", "test_views.py",
             # The reference queries; planted rejected and steward rows are S8.H scenarios.
             "-k", "test_stage_has_one_row_per_business_key_and_run",
             "-k", "test_client_run_metrics_match_base_audit", "-k", "test_fact_measures_match_base_rows"],
            capture_output=True, text=True,
        )
    finally:
        forward.terminate()
    ran = done.stderr.count(" ... ")
    if done.returncode or not ran:
        raise CheckFailed(f"live view reference queries failed: {done.stderr.strip()[-600:]}")
    return {**{f"{name.lower()}_fact_rows": count for name, count in rows.items()}, "metrics_rows": metrics,
            "reference_checks": ran}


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
    untraced = [f"{l['task']}: {l['error']}" for l in every if l.get("error") and not l["task"].startswith("SI_MAINTENANCE.")]
    problems += untraced
    copies = [l["task"] for l in every if l["task"].startswith("SI_REFERENCE.") and l["task"].endswith("_to_dwh")
              and "deletes" not in l["task"] and l["edges"]]
    if len(copies) != 5:
        problems.append(f"SI_REFERENCE traces {len(copies)} source-to-dwh copies; expected 5: {copies}")
    built = subprocess.run(
        ["kubectl", "exec", "deploy/etl-craft-controller", "-c", "controller", "--", "etl-craft",
         "--project", "support_insights", "generate-docs", "--with-warehouse", "--output", "/tmp/acceptance-catalog"],
        capture_output=True, text=True,
    )
    pages = next((int(w) for line in built.stdout.splitlines() if "wrote" in line
                  for w in line.split() if w.isdigit()), 0)
    if built.returncode or not pages:
        problems.append(f"generate-docs failed: {built.stdout.strip()[-300:]} {built.stderr.strip()[-300:]}")
    if problems:
        raise CheckFailed("; ".join(problems))
    return {"upstream_tables": len(upstream), "reference_copies": len(copies), "catalog_pages": pages}


def generate(client: str, rows: int = 1000) -> None:
    """Deliver one batch of ``rows`` source records."""
    subprocess.run(["kubectl", "exec", "deploy/generator", "--", "python",
                    f"generators/client_{client}_data_generator.py", str(rows)], check=True, capture_output=True)


def generator_python(code: str) -> dict:
    """Run ``code`` in the generator pod, which holds the source credentials; it prints one JSON line."""
    done = subprocess.run(["kubectl", "exec", "deploy/generator", "--", "python", "-c", code],
                          capture_output=True, text=True)
    if done.returncode:
        raise CheckFailed(f"generator snippet failed: {done.stderr.strip()[-400:]}")
    return json.loads(done.stdout.strip().splitlines()[-1])


def tasks_of(pipeline: str, run_id: int) -> dict[str, dict]:
    """Each task's summary in a run: status, counts and task_run_id."""
    tasks = cli("status", "--pipeline-code", pipeline, "--run-id", str(run_id))["tasks"]
    return {t["task_code"]: (t["explanation"] or {}).get("task") or {"status": t["status"]} for t in tasks}


def await_mirror(sql: str, ready: Callable[[list[dict]], bool], what: str, minutes: int = 15) -> list[dict]:
    """Query aud_mirror until ``ready``: the Engine DB is cloned into it every five minutes."""
    deadline = time.monotonic() + minutes * 60
    while True:
        rows = trino(sql)
        if ready(rows):
            return rows
        if time.monotonic() > deadline:
            raise CheckFailed(f"aud_mirror did not show {what} within {minutes} minutes")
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


def history_counts(client: str, run_id: int, prs: dict) -> tuple[dict, list[str]]:
    """Landing against history: read = landed rows, duplicates = extra copies, one active version a key."""
    landed = trino(f"SELECT count(*) AS n, count(DISTINCT source_system_identifier) AS k "
                   f"FROM warehouse.lnd.client_{client}_cs_data WHERE pipeline_run_id = {run_id}")[0]
    rows, keys = int(landed["n"]), int(landed["k"])
    if not rows:
        raise CheckFailed(f"lnd.client_{client}_cs_data holds no rows of run {run_id}; a newer batch replaced it")
    inserted, updated = prs.get("insert_count") or 0, prs.get("update_count") or 0
    problems = []
    if prs.get("source_count") != rows:
        problems.append(f"{client}_lnd_to_prs read {prs.get('source_count')}; landing holds {rows}")
    if (prs.get("duplicate_count") or 0) != rows - keys:
        problems.append(f"{client}_lnd_to_prs dropped {prs.get('duplicate_count')} duplicate(s); landing has {rows - keys}")
    if keys - inserted - updated < 0:
        problems.append(f"{client}_lnd_to_prs inserted {inserted} and updated {updated} of {keys} landed key(s)")
    not_one = trino(
        f"SELECT count(*) AS n FROM (SELECT l.source_system_identifier FROM "
        f"(SELECT DISTINCT source_system_identifier FROM warehouse.lnd.client_{client}_cs_data WHERE pipeline_run_id = {run_id}) l "
        f"LEFT JOIN warehouse.prs.client_{client}_cs_data p ON p.source_system_identifier = l.source_system_identifier "
        "AND p.active_flag = 'Y' GROUP BY l.source_system_identifier HAVING count(p.row_id) <> 1)")[0]["n"]
    if int(not_one):
        problems.append(f"{not_one} landed key(s) do not have exactly one active history version")
    return {"landed": rows, "duplicates": rows - keys, "inserted": inserted, "updated": updated,
            "unchanged": keys - inserted - updated}, problems


def ods_outcome(client: str, run_id: int, rules_run: int, changes: int) -> tuple[dict, list[str]]:
    """This run's staged changes: REJECT-flagged rows stay out of ODS, every other row is in it."""
    stage = (f"warehouse.pre_ods.customer_support_stage s WHERE s.load_source = '{client.upper()}' "
             f"AND s.source_pipeline_run_id = {run_id}")
    staged = int(trino(f"SELECT count(*) AS n FROM {stage}")[0]["n"])
    flags = await_mirror(
        "SELECT r.status, count(DISTINCT r.business_rule_key) AS keys, count(r.business_rule_key) AS flags "
        "FROM warehouse.aud_mirror.aud_business_rules_run_log l LEFT JOIN warehouse.aud_mirror.aud_business_rules_results r "
        f"ON r.business_rule_run_id = l.business_rule_run_id WHERE l.task_run_id = {rules_run} GROUP BY r.status",
        bool, f"the rule results of {client}_rules (task run {rules_run})")
    by_status = {row["status"]: (int(row["keys"]), int(row["flags"])) for row in flags if row["status"]}
    rejected = ("CAST(s.row_id AS VARCHAR) IN (SELECT r.business_rule_key FROM warehouse.aud_mirror.aud_business_rules_results r "
                "JOIN warehouse.aud_mirror.aud_business_rules_run_log l ON l.business_rule_run_id = r.business_rule_run_id "
                f"WHERE l.task_run_id = {rules_run} AND r.status = 'REJECT')")
    same = " AND ".join(f"o.{c} IS NOT DISTINCT FROM s.{c}" for c in ODS_VALUES)
    in_ods = ("EXISTS (SELECT 1 FROM warehouse.ods.interactions o WHERE o.source_id = s.source_id "
              "AND o.source_system_identifier = s.source_system_identifier AND o.active_flag = 'Y' "
              f"AND (NOT {UNPROTECTED} OR ({same})))")
    outcome = trino(f"SELECT sum(CASE WHEN {rejected} THEN 1 ELSE 0 END) AS rejected, "
                    f"sum(CASE WHEN NOT {rejected} AND NOT {in_ods} THEN 1 ELSE 0 END) AS missing, "
                    f"sum(CASE WHEN {rejected} AND {in_ods} THEN 1 ELSE 0 END) AS leaked FROM {stage}")[0]
    reject_keys = int(outcome["rejected"] or 0)
    problems = []
    if staged != changes:
        problems.append(f"the stage holds {staged} row(s) of run {run_id}; cdc holds {changes}")
    if reject_keys != by_status.get("REJECT", (0, 0))[0]:
        problems.append(f"{reject_keys} staged row(s) are rejected; the rules flagged {by_status.get('REJECT', (0, 0))[0]} key(s)")
    if int(outcome["missing"] or 0):
        problems.append(f"{outcome['missing']} accepted staged row(s) are not in ods.interactions")
    if int(outcome["leaked"] or 0):
        problems.append(f"{outcome['leaked']} rejected staged row(s) reached ods.interactions")
    # A key several rules flag counts once in *_keys; *_flags counts every rule that flagged it.
    return {"staged": staged, **{f"{s.lower()}_keys": k for s, (k, _) in by_status.items()},
            **{f"{s.lower()}_flags": f for s, (_, f) in by_status.items()}}, problems


def reconcile(client: str, run_id: int) -> dict:
    """Landing -> history -> this run's changes -> stage -> ODS, for one client run."""
    tasks = tasks_of(CLIENTS[client], run_id)
    counts, problems = history_counts(client, run_id, tasks[f"{client}_lnd_to_prs"])
    changes = int(trino(f"SELECT count(*) AS n FROM warehouse.cdc.client_{client}_cs_data WHERE pipeline_run_id = {run_id}")[0]["n"])
    if changes != counts["inserted"] + counts["updated"]:
        problems.append(f"cdc holds {changes} change(s); history inserted {counts['inserted']} and updated {counts['updated']}")
    outcome, more = ods_outcome(client, run_id, tasks[f"{client}_rules"]["task_run_id"], changes)
    doubled = trino("SELECT count(*) AS n FROM (SELECT source_id, source_system_identifier FROM warehouse.ods.interactions "
                    "WHERE active_flag = 'Y' GROUP BY 1, 2 HAVING count(*) > 1)")[0]["n"]
    if int(doubled):
        more.append(f"ods.interactions: {doubled} key(s) have two active rows")
    if problems + more:
        raise CheckFailed(f"{CLIENTS[client]} run {run_id}: " + "; ".join(problems + more))
    return {"run": run_id, **counts, "changes": changes, **outcome}


def check_reconcile(since: datetime) -> dict:
    """Check 2: a fresh batch of each client reconciles from landing through history to ODS."""
    del since
    for client in CLIENTS:
        generate(client)
    delivered = datetime.now(UTC)
    counts, problems = {}, []
    for client, pipeline in CLIENTS.items():
        run = await_run(pipeline, delivered)
        try:
            if run["status"] != "SUCCESS":
                raise CheckFailed(f"{pipeline} run {run['pipeline_run_id']} ended {run['status']}")
            counts |= {f"{client}_{name}": value for name, value in reconcile(client, run["pipeline_run_id"]).items()}
        except CheckFailed as error:
            problems.append(str(error))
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
    generate("beta")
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
    landing = trino(f"SELECT item_key, count(*) AS n, count(DISTINCT source_offset) AS offsets, "
                    f"min(CASE WHEN source_partition = 2 THEN source_offset END) AS first_offset "
                    f"FROM warehouse.lnd.client_beta_cs_data WHERE pipeline_run_id = {run_id} GROUP BY item_key")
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
    while len(signals := trino("SELECT event_key, object_key, etag, size, event_time FROM warehouse.lnd.gamma_object_events "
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


def check_events(since: datetime) -> dict:
    """Check 9 (Gamma): a new object signals once; a repeated signal is consumed and loaded once."""
    del since
    objects, signals, delivered = new_signals(generator_python(OBJECTS))
    # The webhook can record a signal and stop before its receipt; MinIO then delivers it again.
    repeated = signals[0]
    trino("INSERT INTO warehouse.lnd.gamma_object_events SELECT event_key, object_key, etag, size, event_time "
          f"FROM warehouse.lnd.gamma_object_events WHERE object_key = '{repeated['object_key']}'")
    keys = ", ".join("'" + row["event_key"].replace("'", "''") + "'" for row in signals)
    consumed = await_mirror(
        "SELECT event_key, count(*) AS n FROM warehouse.aud_mirror.aud_event_keys "
        f"WHERE event_key IN ({keys}) GROUP BY event_key",
        lambda rows: len(rows) == len(signals), f"the {len(signals)} new Gamma event key(s) consumed")
    problems = [f"event key {row['event_key']} consumed {row['n']} times" for row in consumed if int(row["n"]) != 1]
    # The keys commit when the wait succeeds; the same run lands the objects afterwards.
    run = await_run(CLIENTS["gamma"], delivered)
    if run["status"] != "SUCCESS":
        problems.append(f"{CLIENTS['gamma']} run {run['pipeline_run_id']} that consumed the objects ended {run['status']}")
    names = ", ".join(f"'{key}'" for key in objects)
    loads = {row["source_object"]: row for row in trino(
        "SELECT source_object, source_etag, count(*) AS n, count(DISTINCT source_row) AS distinct_rows "
        f"FROM warehouse.lnd.client_gamma_cs_data WHERE source_object IN ({names}) GROUP BY 1, 2")}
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


CHECKS: dict[str, Callable[[datetime], dict]] = {
    "s8f-runs": check_runs,
    "s8f-incremental": check_incremental,
    "s8f-reconcile": check_reconcile,
    "s8f-views": check_views,
    "s8f-catalog": check_catalog,
    "s8f-partitions": check_partitions,
    "s8f-events": check_events,
}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("results", type=Path)
    parser.add_argument("--since", required=True, type=datetime.fromisoformat)
    parser.add_argument("--check", action="append", choices=sorted(CHECKS))
    args = parser.parse_args()
    folder = args.results / "checks"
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
