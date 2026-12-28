"""Run approved S8.H data scenarios against the configured demo API."""

import argparse
import json
import os
from http.client import HTTPConnection
import sys
from datetime import UTC, datetime
from pathlib import Path
from time import monotonic, sleep
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ci"))

from acceptance import CheckFailed, await_end, cli, dm_run, start_run, tasks_of  # noqa: E402
from runtime import warehouse  # noqa: E402
from operations_checks import deliver  # noqa: E402

PIPELINE = "SI_S8H_TRANSACTIONS"
TABLE = "support_insights.lnd.transactions"
TASK = "load_transactions"


def verify(condition, message):
    if not condition:
        raise CheckFailed(message)


def load(reason):
    run_id = start_run(PIPELINE, f"s8h-{uuid4().hex}", reason)
    result = await_end(PIPELINE, run_id, minutes=5)
    verify(result["status"] == "SUCCESS", f"{PIPELINE} run {run_id} ended {result['status']}")
    return run_id


def transactions():
    return [
        (row["customer_id"], row["amount_cents"])
        for row in warehouse(f"SELECT customer_id, amount_cents FROM {TABLE} ORDER BY amount_cents")
    ]


def erase_transactions(reason):
    initial = load(f"{reason}: load generated keys")
    expected_control = ("s8h-erase-control", 1100)
    verify(transactions() == [
        ("s8h-erase-anonymize", 700), ("s8h-erase-drop", 900), expected_control,
    ], "initial transaction rows differ from the generated fixture")
    registered = []
    try:
        for action in ("DROP", "ANONYMIZE"):
            target = ("--table", TABLE, "--column", "customer_id", "--value", f"s8h-erase-{action.lower()}")
            cli("erase", *target, "--action", action, "--reason", f"{reason}: register {action}")
            registered.append((target, action))
        immediate = transactions()
        verify(immediate == [expected_control], f"immediate erasure returned {immediate}")
        replay = load(f"{reason}: replay generated keys")
        after = transactions()
        verify(after == [(None, 700), expected_control], f"standing erasure replay returned {after}")
    finally:
        for target, action in reversed(registered):
            cli("erase", *target, "--lift", "--reason", f"{reason}: lift fixture {action}")
    return {"counts": {"drop": 1, "anonymize": 1, "controls": 1}, "runs": [initial, replay]}


def rename_task(reason):
    renamed = f"s8h_{TASK}"
    result = cli("rename", "--pipeline", PIPELINE, "--task", TASK, "--to", renamed, "--reason", reason)
    restored = cli("rename", "--pipeline", PIPELINE, "--task", renamed, "--to", TASK,
                   "--reason", f"{reason}: restore fixture task code")
    verify(result["task_id"] == restored["task_id"] and result["pipeline_id"] == restored["pipeline_id"],
           f"{PIPELINE}.{TASK}: identity changed during the rename")
    return {"counts": {"renames": 2}, "task_id": result["task_id"], "pipeline_id": result["pipeline_id"]}


def backfill(reason):
    day = datetime.now(UTC).date().isoformat()
    result = cli("run", "--pipeline-code", PIPELINE, "--backfill", f"{day}:{day}", "--reason", reason)
    verify(result["status"] == "SUCCESS" and len(result["runs"]) == 1,
           f"{PIPELINE} backfill for {day} did not finish a single run successfully")
    return {"counts": {"backfill_days": 1}, "runs": [result["runs"][0]["run"]["pipeline_run_id"]]}


def cancel(reason):
    run_id = start_run(PIPELINE, f"s8h-cancel-{uuid4().hex}", f"{reason}: admit fixture")
    cli("stop", "--pipeline-code", PIPELINE, "--run-id", str(run_id), "--reason", reason)
    result = await_end(PIPELINE, run_id, minutes=5)
    verify(result["status"] == "CANCELLED", f"{PIPELINE} run {run_id} ended {result['status']}")
    return {"counts": {"cancelled": 1}, "runs": [run_id]}


def hold_task(reason):
    task = ("--pipeline-code", PIPELINE, "--task-code", TASK)
    cli("pause", *task, "--outcome", "SKIPPED", "--reason", reason)
    try:
        held = start_run(PIPELINE, f"s8h-hold-{uuid4().hex}", f"{reason}: admit fixture while held")
        await_end(PIPELINE, held, minutes=5)
        status = tasks_of(PIPELINE, held)[TASK]["status"]
        verify(status == "SKIPPED", f"{PIPELINE}.{TASK} run {held} ended {status} during hold")
    finally:
        cli("resume", *task, "--reason", f"{reason}: end fixture task hold")
    resumed = load(f"{reason}: verify a new run after resume")
    return {"counts": {"held": 1, "resumed": 1}, "runs": [held, resumed]}


def trigger_transactions(reason):
    parent = "SI_S8H_TRIGGER"
    parent_id = start_run(parent, f"s8h-trigger-{uuid4().hex}", reason)
    ended = await_end(parent, parent_id, minutes=5)
    verify(ended["status"] == "SUCCESS", f"{parent} run {parent_id} ended {ended['status']}")
    run = cli("status", "--pipeline-code", parent, "--run-id", str(parent_id))["run"]
    children = run["child_run_ids"]
    verify(len(children) == 1, f"{parent} run {parent_id} recorded child runs {children}")
    child_id = children[0]
    child = cli("status", "--pipeline-code", PIPELINE, "--run-id", str(child_id))["run"]
    task = tasks_of(parent, parent_id)["trigger_transactions"]
    verify(child["status"] == "SUCCESS" and child["parent_run_id"] == parent_id,
           f"child {child_id} did not finish SUCCESS for parent {parent_id}")
    verify(child["triggered_by_task_run_id"] == task["task_run_id"],
           f"child {child_id} links to the wrong trigger task run")
    return {"counts": {"parents": 1, "children": 1}, "runs": [parent_id, child_id]}


def recover_transactions(reason):
    pipeline = "SI_S8H_RECOVERY"
    check_task = "check_generated_input"
    run_id = start_run(pipeline, f"s8h-recover-{uuid4().hex}", f"{reason}: admit bad generated input")
    initial = await_end(pipeline, run_id, minutes=5)
    first = tasks_of(pipeline, run_id)
    failed = first[check_task]
    verify(initial["status"] == "FAILED" and failed["status"] == "FAILED",
           f"{pipeline} run {run_id} did not report the generated input failure")
    verify("s8h-erase-control" in (failed.get("error_message") or ""),
           f"{pipeline} run {run_id} failed for a reason other than the generated control key")
    repair = "SI_S8H_RECOVERY_REPAIR"
    repair_id = start_run(repair, f"s8h-repair-{uuid4().hex}", f"{reason}: correct only the generated key")
    verify(await_end(repair, repair_id, minutes=5)["status"] == "SUCCESS",
           f"{repair} run {repair_id} did not correct the generated key")
    cli("run", "--pipeline-code", pipeline, "--run-id", str(run_id), "--recover",
        "--request-key", f"s8h-recovery-{uuid4().hex}", "--reason", reason)
    deadline = monotonic() + 300
    while monotonic() < deadline:
        after = tasks_of(pipeline, run_id)
        if after[check_task]["attempt_count"] > failed["attempt_count"]:
            break
        sleep(2)
    else:
        raise CheckFailed(f"{pipeline} run {run_id} did not start a new attempt for {check_task}")
    ended = await_end(pipeline, run_id, minutes=5)
    after = tasks_of(pipeline, run_id)
    restored = load(f"{reason}: restore original generated rows")
    verify(ended["status"] == "SUCCESS", f"{pipeline} run {run_id} ended {ended['status']} after recovery")
    verify(after["trigger_transactions"]["attempt_count"] == first["trigger_transactions"]["attempt_count"],
           f"{pipeline} run {run_id} repeated the completed trigger")
    result = cli("status", "--pipeline-code", pipeline, "--run-id", str(run_id))["run"]
    verify(len(result["child_run_ids"]) == 1, f"{pipeline} run {run_id} triggered a second child")
    return {"counts": {"recovered": 1, "child_runs": 1}, "runs": [run_id, repair_id, restored]}


def redact_erasure_key(reason):
    value = f"s8h-redaction-{uuid4().hex}"
    since = datetime.now(UTC).isoformat()
    result = cli("erase", "--table", TABLE, "--column", "customer_id", "--value", value,
                 "--dry-run", "--reason", reason)
    audit = cli("audit", "--mine", "--since", since)
    matching = [entry for entry in audit["actions"]
                if entry["command"] == "erase" and entry["arguments"].get("reason") == reason]
    verify(len(matching) == 1, f"expected one erasure audit record for {reason}, found {len(matching)}")
    verify(value not in json.dumps(result) and value not in json.dumps(matching[0]),
           "raw generated erasure key appeared in the result or audit record")
    verify(matching[0]["actor"] == cli("whoami")["name"], "erasure audit actor differs from CLI actor")
    return {"counts": {"masked_results": 1, "masked_audit_rows": 1}, "action_id": matching[0]["action_id"]}


def late_publication(reason):
    records = []
    for batch in ("late_update", "late_update:2"):
        deliver("alpha", batch)
        source_id = start_run("SI_CLIENT_ALPHA", f"s8h-late-{uuid4().hex}", f"{reason}: load {batch}")
        source = await_end("SI_CLIENT_ALPHA", source_id)
        verify(source["status"] == "SUCCESS", f"Alpha run {source_id} ended {source['status']}")
        dm_id, _ = dm_run(f"s8h-late-{uuid4().hex}", f"{reason}: publish {batch}")
        records.extend((source_id, dm_id))
        if batch == "late_update":
            verify(late_versions() == [("2026-01-02", "Y")],
                   "the first generated delivery did not create its single active January 2 version")
    versions = late_versions()
    verify(versions == [("2026-01-01", "Y"), ("2026-01-02", "N")],
           f"the late generated delivery created unexpected published versions {versions}")
    return {"counts": {"versions": len(versions), "active_versions": 1}, "runs": records}


def late_versions():
    rows = warehouse(
        "SELECT CAST(CAST(interaction_date AS DATE) AS VARCHAR) AS event_day, active_flag "
        "FROM support_insights.dm.customer_support_fact "
        "WHERE source_id = 1 AND source_system_identifier = 'CLIENT_ALPHA-90023' "
        "ORDER BY event_day, active_flag"
    )
    return [(row["event_day"], row["active_flag"]) for row in rows]


def cancel_isolation(reason):
    gamma = "SI_CLIENT_GAMMA"
    history = cli("history", "--pipeline-code", gamma, "--all", "--limit", "10")["entries"]
    active = [run for run in history if run["status"] == "IN-PROGRESS"]
    verify(len(active) == 1, "expected one active Gamma event wait before cancellation")
    other_id = active[0]["pipeline_run_id"]
    unrelated = cli("status", "--pipeline-code", gamma, "--run-id", str(other_id))
    verify(any(wait["task_code"] == "gamma_wait_objects" for wait in unrelated["run"]["pending_waits"]),
           f"Gamma run {other_id} has not recorded its event wait")
    result = cancel(reason)
    status = cli("status", "--pipeline-code", gamma, "--run-id", str(other_id))["run"]["status"]
    verify(status == "IN-PROGRESS", f"unrelated Gamma run {other_id} changed to {status}")
    result["counts"]["unrelated_runs_still_active"] = 1
    result["unrelated_run"] = other_id
    return result


def retry_trigger(reason):
    pipeline = "SI_S8H_TRIGGER_RETRY"
    run_id = start_run(pipeline, f"s8h-trigger-retry-{uuid4().hex}", reason)
    ended = await_end(pipeline, run_id, minutes=10)
    verify(ended["status"] == "FAILED", f"expected the generated child failure, got {ended['status']}")
    run = cli("status", "--pipeline-code", pipeline, "--run-id", str(run_id))["run"]
    children = run["child_run_ids"]
    verify(len(children) == 1, f"trigger retry admitted {len(children)} children")
    trigger = tasks_of(pipeline, run_id)["trigger_failing_child"]
    verify(trigger["attempt_count"] == 2 and trigger["status"] == "FAILED",
           f"run {run_id} did not exhaust its one trigger retry")
    child = cli("status", "--pipeline-code", "SI_S8H_RECOVERY", "--run-id", str(children[0]))["run"]
    verify(child["status"] == "FAILED" and child["parent_run_id"] == run_id,
           f"child {children[0]} has the wrong outcome or parent")
    return {"counts": {"attempts": 2, "children": 1}, "runs": [run_id, children[0]]}


def connector_secret_redaction(reason):
    pipeline = "SI_S8H_REDACTION"
    run_id = start_run(pipeline, f"s8h-redaction-{uuid4().hex}", reason)
    ended = await_end(pipeline, run_id, minutes=5)
    verify(ended["status"] == "SUCCESS", f"{pipeline} run {run_id} ended {ended['status']}")
    attempts = tasks_of(pipeline, run_id)["redact_probe"]["attempts"]
    verify(len(attempts) == 1, f"{pipeline} run {run_id}: expected a single attempt")
    attempt_id = attempts[0]["attempt_id"]
    api = HTTPConnection("localhost", 8080, timeout=30)
    try:
        api.request("GET", f"/api/v1/projects/support_insights/attempts/{attempt_id}/log",
                    headers={"Authorization": f"Bearer {os.environ['ETL_CRAFT_TOKEN']}"})
        response = api.getresponse()
        log = response.read()
        verify(response.status == 200, f"attempt {attempt_id} log returned HTTP {response.status}")
    finally:
        api.close()
    verify(b"S8.H connector canary: [REDACTED]" in log, "stored attempt log omitted the masked canary")
    verify(f"synthetic-s8h-redaction:{run_id}".encode() not in log, "stored attempt log exposed the generated canary")
    return {"counts": {"masked_connector_values": 1, "masked_attempt_logs": 1},
            "runs": [run_id], "attempt_id": attempt_id}


def recover_handed_off(reason):
    """Recover runs whose handed-off trigger lost its agent before reporting the exit."""
    pipeline, check_task = "SI_S8H_RECOVERY", "check_generated_input"
    runs = [int(run) for run in os.environ["S8H_HANDED_OFF_RUNS"].split(",")]
    reconciled = cli("reconcile", "--pipeline-code", pipeline, "--attest-ended",
                     "--reason", f"{reason}: record exits whose agent instance is gone")
    first = {run: tasks_of(pipeline, run) for run in runs}
    repair = "SI_S8H_RECOVERY_REPAIR"
    repair_id = start_run(repair, f"s8h-repair-{uuid4().hex}", f"{reason}: correct only the generated key")
    verify(await_end(repair, repair_id, minutes=5)["status"] == "SUCCESS",
           f"{repair} run {repair_id} did not correct the generated key")
    try:
        for run in runs:
            cli("run", "--pipeline-code", pipeline, "--run-id", str(run), "--recover",
                "--request-key", f"s8h-handed-off-{uuid4().hex}", "--reason", f"{reason}: run {run}")
            ended = await_end(pipeline, run, minutes=5)
            after = tasks_of(pipeline, run)
            verify(ended["status"] == "SUCCESS", f"{pipeline} run {run} ended {ended['status']} after recovery")
            verify(after[check_task]["attempt_count"] > first[run][check_task]["attempt_count"],
                   f"{pipeline} run {run} did not start a new attempt for {check_task}")
            verify(after["trigger_transactions"]["attempt_count"]
                   == first[run]["trigger_transactions"]["attempt_count"],
                   f"{pipeline} run {run} repeated the completed trigger")
            children = cli("status", "--pipeline-code", pipeline, "--run-id", str(run))["run"]["child_run_ids"]
            verify(len(children) == 1, f"{pipeline} run {run} recorded child runs {children}")
    finally:
        restored = load(f"{reason}: restore original generated rows")
    return {"counts": {"recovered": len(runs), "repairs": 1}, "reconcile": reconciled,
            "runs": [*runs, repair_id, restored]}


def in_flight(pipeline, run_id):
    """The trigger's attempt is claimed or running and has not admitted its child yet."""
    run = cli("status", "--pipeline-code", pipeline, "--run-id", str(run_id))
    task = next(t for t in run["tasks"] if t["task_code"] == "trigger_transactions")
    attempts = ((task["explanation"] or {}).get("task") or {}).get("attempts") or []
    claimed = any(attempt["status"] in ("CLAIMED", "RUNNING") for attempt in attempts)
    return claimed and not run["run"]["child_run_ids"]


def drain_trigger(reason):
    """A DRAIN pause of the parent lets its in-flight trigger admit the child and finish.

    The drained run itself stays IN-PROGRESS until resume, as run control documents for DRAIN.
    """
    parent, discarded = "SI_S8H_TRIGGER", []
    for _ in range(3):
        run_id = start_run(parent, f"s8h-drain-{uuid4().hex}", f"{reason}: admit the trigger")
        deadline = monotonic() + 120
        while not in_flight(parent, run_id):
            verify(monotonic() < deadline, f"{parent} run {run_id} never showed an in-flight trigger")
        cli("pause", "--pipeline-code", parent, "--active-runs", "DRAIN",
            "--reason", f"{reason}: drain during run {run_id}")
        paused_at = datetime.now(UTC)
        try:
            deadline = monotonic() + 300
            while (trigger := tasks_of(parent, run_id)["trigger_transactions"])["status"] == "IN-PROGRESS":
                verify(monotonic() < deadline, f"{parent} run {run_id}: the trigger did not end while drained")
                sleep(5)
            held = cli("status", "--pipeline-code", parent, "--run-id", str(run_id))["run"]
        finally:
            cli("resume", "--pipeline-code", parent, "--reason", f"{reason}: end the drain")
        ended = await_end(parent, run_id, minutes=5)
        children = held["child_run_ids"]
        verify(len(children) == 1, f"{parent} run {run_id} recorded child runs {children}")
        child = cli("status", "--pipeline-code", PIPELINE, "--run-id", str(children[0]))["run"]
        if datetime.fromisoformat(child["start_date"]) <= paused_at:
            discarded.append(run_id)
            continue
        verify(trigger["status"] == "SUCCESS" and trigger["attempt_count"] == 1,
               f"{parent} run {run_id}: trigger {trigger['status']} after {trigger['attempt_count']} "
               f"attempt(s) while drained: {trigger.get('error_message')}")
        verify(held["status"] == "IN-PROGRESS", f"{parent} run {run_id} was {held['status']} while drained")
        verify(ended["status"] == "SUCCESS", f"{parent} run {run_id} ended {ended['status']} after resume")
        verify(child["status"] == "SUCCESS" and child["parent_run_id"] == run_id,
               f"child {children[0]} did not finish SUCCESS for parent {run_id}")
        return {"counts": {"drained_triggers": 1, "children": 1, "too_late": len(discarded)},
                "paused_at": paused_at.isoformat(), "child_started_at": child["start_date"],
                "runs": [run_id, children[0], *discarded]}
    raise CheckFailed(f"the child was admitted before the pause in runs {discarded}")


def paused_child_trigger(reason):
    """A trigger whose child pipeline is paused fails at once and names the unpause remedy."""
    parent = "SI_S8H_TRIGGER"
    cli("pause", "--pipeline-code", PIPELINE, "--active-runs", "DRAIN",
        "--reason", f"{reason}: pause the child")
    resumed = False
    try:
        run_id = start_run(parent, f"s8h-paused-child-{uuid4().hex}", f"{reason}: admit the trigger")
        started = monotonic()
        ended = await_end(parent, run_id, minutes=5)
        seconds = round(monotonic() - started)
        trigger = tasks_of(parent, run_id)["trigger_transactions"]
        message = trigger.get("error_message") or ""
        verify(ended["status"] == "FAILED" and trigger["status"] == "FAILED",
               f"{parent} run {run_id} ended {ended['status']}, trigger {trigger['status']}")
        verify(trigger["child_run_ids"] == [], f"{parent} run {run_id} admitted child {trigger['child_run_ids']}")
        for part in (f"child pipeline {PIPELINE} is paused (DRAIN)",
                     f"resume {PIPELINE}, then recover run {run_id}"):
            verify(part in message, f"{parent} run {run_id} stored {message!r}; expected {part!r}")
        verify("agent task process exited" not in message, f"stored error lost its class: {message!r}")
        cli("resume", "--pipeline-code", PIPELINE, "--reason", f"{reason}: follow the remedy")
        resumed = True
        cli("run", "--pipeline-code", parent, "--run-id", str(run_id), "--recover",
            "--request-key", f"s8h-paused-child-{uuid4().hex}", "--reason", f"{reason}: follow the remedy")
        recovered = await_end(parent, run_id, minutes=5)
        children = cli("status", "--pipeline-code", parent, "--run-id", str(run_id))["run"]["child_run_ids"]
        verify(recovered["status"] == "SUCCESS" and len(children) == 1,
               f"{parent} run {run_id} ended {recovered['status']} with children {children} after the remedy")
    finally:
        if not resumed:
            cli("resume", "--pipeline-code", PIPELINE, "--reason", f"{reason}: end the child pause")
    return {"counts": {"refused_triggers": 1, "recovered": 1, "children": 1},
            "seconds_to_fail": seconds, "error_message": message, "runs": [run_id, children[0]]}


CHECKS = {
    "s8h-b-backfill": backfill,
    "s8h-b-cancellation": cancel,
    "s8h-b-rename": rename_task,
    "s8h-b-task-hold": hold_task,
    "s8h-b-trigger": trigger_transactions,
    "s8h-b-recovery": recover_transactions,
    "s8h-b-redact-erasure": redact_erasure_key,
    "s8h-b-late-publication": late_publication,
    "s8h-b-cancel-isolation": cancel_isolation,
    "s8h-b-trigger-retry": retry_trigger,
    "s8h-b-connector-redaction": connector_secret_redaction,
    "s8h-b-transactions-erasure": erase_transactions,
    "s8h-b-recover-handed-off": recover_handed_off,
    "s8h-b-drain-trigger": drain_trigger,
    "s8h-b-paused-child-trigger": paused_child_trigger,
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    parser.add_argument("--check", choices=CHECKS, action="append", required=True)
    args = parser.parse_args()
    actor = cli("whoami")["name"]
    scenarios = args.results / "scenarios"
    scenarios.mkdir(parents=True, exist_ok=True)
    failed = False
    for name in args.check:
        reason = f"S8.H generated transactions check {name}"
        record = {"actor": actor, "reason": reason}
        try:
            record.update(outcome="passed", **CHECKS[name](reason))
        except CheckFailed as error:
            record.update(outcome="failed", counts={"failures": 1}, failure=str(error))
            failed = True
        (scenarios / f"{name}.json").write_text(json.dumps(record, indent=2) + "\n")
        print(f"{name}: {record['outcome']} {record.get('failure', '')}", flush=True)
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
