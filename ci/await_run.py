"""Wait for one pipeline run to end SUCCESS through the etl-craft command line, or fail naming it.

    await_run.py PIPELINE --run-id ID        that exact run
    await_run.py PIPELINE --after ISO_UTC    the first run started at or after that instant
    await_run.py PIPELINE --ended-after ISO_UTC
                                             the first run that ended at or after that instant; an
                                             event-driven pipeline's run is already waiting when
                                             the delivery arrives

The command line is ``ETL_CRAFT_CLI`` (default ``etl-craft``) with ``--api``, ``--project`` and the
token taken from the environment as for any other call.
"""

import argparse
import json
import os
import shlex
import subprocess
import sys
import time
from datetime import datetime

ENDED_BADLY = {"FAILED", "CANCELLED", "SKIPPED"}


def cli(*args: str) -> dict:
    command = [*shlex.split(os.environ.get("ETL_CRAFT_CLI", "etl-craft")), *args, "--format", "json"]
    return json.loads(subprocess.run(command, check=True, capture_output=True, text=True).stdout)


def current(pipeline: str, args: argparse.Namespace) -> dict | None:
    if args.run_id is not None:
        return cli("status", "--pipeline-code", pipeline, "--run-id", args.run_id)["run"]
    runs = cli("history", "--pipeline-code", pipeline, "--all", "--limit", "20")["entries"]
    if args.after is not None:
        found = [r for r in runs if datetime.fromisoformat(r["start_date"]) >= args.after]
    else:
        found = [r for r in runs if r["end_date"] and datetime.fromisoformat(r["end_date"]) >= args.ended_after]
    return min(found, key=lambda r: r["pipeline_run_id"]) if found else None


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("pipeline")
    which = parser.add_mutually_exclusive_group(required=True)
    which.add_argument("--run-id")
    which.add_argument("--after", type=datetime.fromisoformat)
    which.add_argument("--ended-after", type=datetime.fromisoformat)
    parser.add_argument("--timeout-minutes", type=int, default=60)
    args = parser.parse_args()
    deadline = time.monotonic() + args.timeout_minutes * 60
    while time.monotonic() < deadline:
        run = current(args.pipeline, args)
        status = run and run["status"]
        if status == "SUCCESS":
            print(f"{args.pipeline} run {run['pipeline_run_id']} SUCCESS")
            return 0
        if status in ENDED_BADLY:
            print(
                f"{args.pipeline} run {run['pipeline_run_id']} ended {status}; expected SUCCESS; "
                f"inspect: etl-craft status --pipeline-code {args.pipeline} "
                f"--run-id {run['pipeline_run_id']}",
                file=sys.stderr,
            )
            return 1
        time.sleep(10)
    wanted = (
        f"run {args.run_id}" if args.run_id
        else f"a run started after {args.after:%Y-%m-%dT%H:%M:%SZ}" if args.after
        else f"a run ending after {args.ended_after:%Y-%m-%dT%H:%M:%SZ}"
    )
    print(f"{args.pipeline}: {wanted} did not end within {args.timeout_minutes} minutes", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
