"""Wait for one pipeline run to end SUCCESS through the etl-craft command line, or fail naming it.

    await_run.py PIPELINE --run-id ID        that exact run
    await_run.py PIPELINE --after ISO_UTC    the first run started at or after that instant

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


def current(pipeline: str, run_id: str | None, after: datetime | None) -> dict | None:
    if run_id is not None:
        return cli("status", "--pipeline-code", pipeline, "--run-id", run_id)["run"]
    runs = cli("history", "--pipeline-code", pipeline, "--all", "--limit", "20")["entries"]
    started = [r for r in runs if datetime.fromisoformat(r["start_date"]) >= after]
    return min(started, key=lambda r: r["pipeline_run_id"]) if started else None


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("pipeline")
    which = parser.add_mutually_exclusive_group(required=True)
    which.add_argument("--run-id")
    which.add_argument("--after", type=datetime.fromisoformat)
    parser.add_argument("--timeout-minutes", type=int, default=60)
    args = parser.parse_args()
    deadline = time.monotonic() + args.timeout_minutes * 60
    while time.monotonic() < deadline:
        run = current(args.pipeline, args.run_id, args.after)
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
    wanted = f"run {args.run_id}" if args.run_id else f"a run started after {args.after:%Y-%m-%dT%H:%M:%SZ}"
    print(f"{args.pipeline}: {wanted} did not end within {args.timeout_minutes} minutes", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
