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


CHECKS: dict[str, Callable[[datetime], dict]] = {
    "s8f-runs": check_runs,
    "s8f-incremental": check_incremental,
    "s8f-views": check_views,
    "s8f-catalog": check_catalog,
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
