"""S8.H run-control checks: operations on the running demo. Each writes RESULTS/scenarios/<id>.json.

    operations_checks.py RESULTS --target disposable [--check ID ...]

These checks start, hold, stop and pause runs, so like acceptance.py's write checks they refuse
``--target prod``. They use SI_VIEWS (two idempotent view tasks) and SI_DM, whose stored
watermark makes extra runs safe. Each check leaves every pause it made resumed.
"""

import argparse
import json
import subprocess
import sys
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

from acceptance import (
    ENDED_BADLY,
    CheckFailed,
    await_end,
    cli,
    hold,
    signal,
    start_run,
    tasks_of,
    trino,
)

VIEWS, DM = "SI_VIEWS", "SI_DM"
HELD_TASK = "data_metrics_view"
STAMP = datetime.now(UTC).strftime("%Y%m%dT%H%M%S")


def key(name: str) -> str:
    return f"s8h-{name}-{STAMP}"


def statuses(pipeline: str, run_id: int) -> dict[str, str]:
    return {task: summary["status"] for task, summary in tasks_of(pipeline, run_id).items()}


def check_task_hold() -> dict:
    """Standing task holds: a held task takes its outcome; after resume the next run runs it."""
    cli("pause", "--pipeline-code", VIEWS, "--task-code", HELD_TASK, "--outcome", "SKIPPED",
        "--reason", "S8.H standing task hold")
    try:
        held = start_run(VIEWS, key("held"), "S8.H run while a task is held")
        await_end(VIEWS, held)
        during = statuses(VIEWS, held)
    finally:
        cli("resume", "--pipeline-code", VIEWS, "--task-code", HELD_TASK, "--reason", "S8.H end the task hold")
    if during.get(HELD_TASK) != "SKIPPED" or during.get("customer_support_fact_view") != "SUCCESS":
        raise CheckFailed(f"{VIEWS} run {held} while {HELD_TASK} was held: {during}; expected it SKIPPED, the other SUCCESS")
    resumed = start_run(VIEWS, key("resumed"), "S8.H run after the task hold ended")
    await_end(VIEWS, resumed)
    after = statuses(VIEWS, resumed)
    if after.get(HELD_TASK) != "SUCCESS":
        raise CheckFailed(f"{VIEWS} run {resumed} after resume: {after}; expected {HELD_TASK} SUCCESS")
    return {"held_runs": 1, "resumed_runs": 1}


def watermark() -> object:
    return cli("offset", "--pipeline-code", DM, "--task-code", "ods_to_dm")["offset_value"]


def others_running(excluded: int) -> dict[tuple[str, int], str]:
    found = {}
    for pipeline in cli("pipelines")["pipelines"]:
        code = pipeline["pipeline_code"]
        for run in cli("history", "--pipeline-code", code, "--all", "--limit", "5")["entries"]:
            if run["status"] in ("IN-PROGRESS", "QUEUED") and (code, run["pipeline_run_id"]) != (DM, excluded):
                found[code, run["pipeline_run_id"]] = run["status"]
    return found


def check_cancellation() -> dict:
    """Task and pipeline cancellation and SQL watermarks: stopping one run ends only it, and a
    stopped DM attempt leaves the stored watermark where it was."""
    before = watermark()
    run = start_run(DM, key("stopped"), "S8.H stop one run")
    attempt = hold(DM, run, "ods_to_dm")
    try:
        running = others_running(run)
        cli("stop", "--pipeline-code", DM, "--run-id", str(run), "--reason", "S8.H stop one run")
        ended = await_end(DM, run)
    finally:
        try:
            signal(attempt, "CONT")
        except CheckFailed:
            pass  # The stop already ended the held process, which is the expected path.
    if ended["status"] not in ENDED_BADLY:
        raise CheckFailed(f"{DM} run {run} after stop: {ended['status']}; expected it to end without success")
    harmed = [
        (code, run_id) for code, run_id in running
        if next(r for r in cli("history", "--pipeline-code", code, "--all", "--limit", "20")["entries"]
                if r["pipeline_run_id"] == run_id)["status"] in ENDED_BADLY
    ]
    if harmed:
        raise CheckFailed(f"stopping {DM} run {run} also ended {harmed} badly")
    if watermark() != before:
        raise CheckFailed(f"{DM}.ods_to_dm watermark moved from {before} to {watermark()} after a stopped run")
    return {"stopped_runs": 1, "other_runs_untouched": len(running)}


def check_run_parameters() -> dict:
    """Run parameters: an override is recorded on its run, and the stored checkpoint still wins."""
    value = "2026-01-02T00:00:00+00:00"
    run = int(cli("run", "--pipeline-code", DM, "--init-only", "--request-key", key("param"),
                  "--param", f"ods_to_dm.WATERMARK_START={value}",
                  "--reason", "S8.H one-run parameter override")["run"]["pipeline_run_id"])
    ended = await_end(DM, run)
    recorded = cli("status", "--pipeline-code", DM, "--run-id", str(run))["run"]["parameter_overrides"]
    if ended["status"] != "SUCCESS" or json.dumps(recorded).find(value) < 0:
        raise CheckFailed(f"{DM} run {run}: {ended['status']}, overrides {recorded}; expected SUCCESS with {value}")
    window = tasks_of(DM, run)["ods_to_dm"].get("watermark_from") or ""
    if window.startswith("2026-01-02"):
        raise CheckFailed(f"{DM} run {run} read from the override {window}; the stored checkpoint must win")
    return {"runs": 1}


ALPHA = "SI_CLIENT_ALPHA"
ERASED = ("warehouse.lnd.client_alpha_cs_data", "interaction_id", "90035")


def deliver(client: str, scenario: str) -> None:
    done = subprocess.run(["kubectl", "exec", "deploy/generator", "--", "python",
                           f"generators/client_{client}_data_generator.py", "--scenario", scenario],
                          capture_output=True, text=True, check=False)
    if done.returncode:
        raise CheckFailed(f"the {client} generator could not deliver {scenario}: {done.stderr.strip()[-300:]}")


def load_alpha(name: str) -> None:
    """Run Alpha once under a fresh key. A scheduled run already in progress leaves ours QUEUED,
    and the controller admits it when that run ends, so follow it by its key."""
    run_key = key(name)
    try:
        run = start_run(ALPHA, run_key, f"S8.H erasure check: {name}")
    except CheckFailed:
        entries = cli("history", "--pipeline-code", ALPHA, "--all", "--limit", "20")["entries"]
        queued = [e["pipeline_run_id"] for e in entries if e["run_key"] == run_key and e["status"] == "QUEUED"]
        if not queued:
            raise
        run = queued[0]
    ended = await_end(ALPHA, run)
    if ended["status"] != "SUCCESS":
        raise CheckFailed(f"{ALPHA} run {run} ({name}) ended {ended['status']}; expected SUCCESS")


LOCK_UNAVAILABLE = 14  # etl-craft's exit code when another attempt holds the target lock


def erase(*flags: str) -> dict:
    """Erase waits out Alpha's scheduled loads: a load holds the landing lock for minutes."""
    table, column, value = ERASED
    for _ in range(20):
        try:
            return cli("erase", "--table", table, "--column", column, "--value", value, *flags)
        except CheckFailed as error:
            if getattr(error, "exit_code", None) != LOCK_UNAVAILABLE:
                raise
            last = error
    raise CheckFailed(f"{table} stayed locked for 20 erase tries (30 s each): {last}")


def present(tables: list[str]) -> dict[str, int]:
    column, value = ERASED[1:]
    return {t: int(trino(f"SELECT count(*) AS n FROM {t} WHERE {column} = '{value}'")[0]["n"]) for t in tables}


def check_erasure() -> dict:
    """Personal-data erasure: a registered key leaves every covered table and stays out after a resend."""
    preview = erase("--dry-run", "--reason", "S8.H erasure preview")["tables"]
    mine = preview[0]["key_hmac"]
    if any(e["key_hmac"] == mine and e["active_flag"] == "Y" for e in cli("erase", "--list")["entries"]):
        erase("--lift", "--reason", "S8.H erasure check: start from a delivered key")
    deliver("alpha", "erasure_resend")
    load_alpha("erasure-first")
    covered = [t["table"] for t in preview]
    if not present(covered)[covered[-1]]:
        raise CheckFailed(f"key {ERASED[2]} did not reach {covered[-1]} before erasure; expected the first delivery loaded")
    result = erase("--reason", "S8.H erasure of a generated scenario key")
    after_erase = present(covered)
    deliver("alpha", "erasure_resend:2")
    load_alpha("erasure-resend")
    after_resend = present(covered)
    if any(after_erase.values()) or any(after_resend.values()):
        raise CheckFailed(f"key {ERASED[2]} rows after erasure {after_erase}, after the resend {after_resend}; "
                          "expected none in every covered table")
    return {"covered_tables": len(covered), "unfollowed": len(result.get("unfollowed") or []),
            "deleted_rows": sum(t["rows"] for t in result["tables"])}


CHECKS: dict[str, Callable[[], dict]] = {
    "s8h-task-hold": check_task_hold,
    "s8h-cancellation": check_cancellation,
    "s8h-run-parameters": check_run_parameters,
    "s8h-erasure": check_erasure,
}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("results", type=Path)
    parser.add_argument("--target", choices=("prod", "disposable"), default="prod")
    parser.add_argument("--check", action="append", choices=sorted(CHECKS))
    args = parser.parse_args()
    if args.target == "prod":
        parser.error("PROD refuses these run-control checks; expected --target disposable (they start, hold and stop runs)")
    folder = args.results / "scenarios"
    folder.mkdir(parents=True, exist_ok=True)
    failed = 0
    for name in args.check or list(CHECKS):
        try:
            result = {"outcome": "passed", "counts": CHECKS[name]()}
        except CheckFailed as error:
            result, failed = {"outcome": "failed", "counts": {"failures": 1}, "reason": str(error)}, failed + 1
        (folder / f"{name}.json").write_text(json.dumps(result, indent=2) + "\n")
        print(f"{name}: {result['outcome']}" + (f" - {result.get('reason')}" if result["outcome"] != "passed" else ""))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
