"""Run approved S8.H data scenarios against the configured demo API."""

import argparse
import json
import sys
from datetime import UTC, datetime
from pathlib import Path
from time import monotonic, sleep
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ci"))

from acceptance import CheckFailed, await_end, cli, start_run, tasks_of, trino  # noqa: E402

PIPELINE = "SI_S8H_TRANSACTIONS"
TABLE = "warehouse.lnd.transactions"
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
        for row in trino(f"SELECT customer_id, amount_cents FROM {TABLE} ORDER BY amount_cents")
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


CHECKS = {
    "s8h-b-backfill": backfill,
    "s8h-b-cancellation": cancel,
    "s8h-b-rename": rename_task,
    "s8h-b-task-hold": hold_task,
    "s8h-b-trigger": trigger_transactions,
    "s8h-b-recovery": recover_transactions,
    "s8h-b-redact-erasure": redact_erasure_key,
    "s8h-b-transactions-erasure": erase_transactions,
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
