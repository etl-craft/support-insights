"""Write each pipeline's latest runs' log zips into a folder, for the e2e evidence.

    collect_logs.py FOLDER [--runs N]

The command line is ``ETL_CRAFT_CLI`` (default ``etl-craft``), as in await_run.py.
"""

import argparse
import json
import os
import shlex
import subprocess
from pathlib import Path


def cli(*args: str) -> str:
    command = [*shlex.split(os.environ.get("ETL_CRAFT_CLI", "etl-craft")), *args]
    return subprocess.run(command, check=True, capture_output=True, text=True).stdout


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("folder", type=Path)
    parser.add_argument("--runs", type=int, default=5)
    args = parser.parse_args()
    args.folder.mkdir(parents=True, exist_ok=True)
    pipelines = json.loads(cli("pipelines", "--format", "json"))["pipelines"]
    for code in (pipeline["pipeline_code"] for pipeline in pipelines):
        history = cli("history", "--pipeline-code", code, "--all", "--limit", str(args.runs), "--format", "json")
        for run in json.loads(history)["entries"]:
            run_id = str(run["pipeline_run_id"])
            cli("logs", "--pipeline-code", code, "--run-id", run_id, "--zip", str(args.folder / f"{code}-{run_id}.zip"))


if __name__ == "__main__":
    main()
