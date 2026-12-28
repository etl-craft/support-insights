"""Write the release results manifest (etl-craft release/README.md, "Support Insights evidence").

Each acceptance check writes RESULTS/checks/<id>.json and each scenario RESULTS/scenarios/<id>.json:
an object with ``outcome`` and ``counts``. The uploaded evidence link is added to every entry.

    manifest.py RESULTS --wheel-sha256 SHA --started-at ISO --evidence URL [--warehouse KEY] --out FILE

``--warehouse`` names the warehouse the run used (S8.L): ``trino_iceberg``, the k3d demo's, by
default; for a compose run, the key given to ci/warehouse-run.sh.
"""

import argparse
import json
import re
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path


def entries(folder: Path, evidence: str) -> list[dict]:
    found = []
    for path in sorted(folder.glob("*.json")):
        result = json.loads(path.read_text())
        found.append(
            {
                "id": path.stem,
                "outcome": result["outcome"],
                "counts": result["counts"],
                "evidence": [*result.get("evidence", []), evidence],
            }
        )
    return found


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("results", type=Path)
    parser.add_argument("--wheel-sha256", required=True)
    parser.add_argument("--started-at", required=True)
    parser.add_argument("--evidence", required=True)
    parser.add_argument("--warehouse", default="trino_iceberg",
                        choices=("trino_iceberg", "postgres", "duckdb", "snowflake_iceberg", "databricks_iceberg"))
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if not re.fullmatch(r"[0-9a-f]{64}", args.wheel_sha256):
        print(f"--wheel-sha256 {args.wheel_sha256!r}: expected 64 lowercase hex digits", file=sys.stderr)
        return 1
    if not args.evidence.startswith("https://"):
        print(f"--evidence {args.evidence!r}: expected an absolute https:// link", file=sys.stderr)
        return 1
    commit = subprocess.run(["git", "rev-parse", "HEAD"], check=True, capture_output=True, text=True)
    manifest = {
        "demo_commit": commit.stdout.strip(),
        "wheel_sha256": args.wheel_sha256,
        "warehouse": args.warehouse,
        "started_at": args.started_at,
        "ended_at": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "checks": entries(args.results / "checks", args.evidence),
        "scenarios": entries(args.results / "scenarios", args.evidence),
    }
    args.out.write_text(json.dumps(manifest, indent=2) + "\n")
    print(f"{args.out}: {len(manifest['checks'])} checks, {len(manifest['scenarios'])} scenarios")
    return 0


if __name__ == "__main__":
    sys.exit(main())
