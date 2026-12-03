#!/bin/sh
# Recreate the local demo USER accounts recorded in the gitignored .env.demo-users, with the same
# names and passwords, after a new Engine DB: each steward gets project CAN_VIEW and CAN_UPLOAD on
# the four steward pipelines. The file is read only here; no name or password is printed.
# An account that already exists is left as it is.
set -eu
umask 077
[ -f .env.demo-users ] || { echo '.env.demo-users: not found; nothing to recreate' >&2; exit 0; }
ETL_CRAFT_TOKEN=$(cat .state/host-token)
export ETL_CRAFT_TOKEN
.state/cli/venv/bin/python - <<'PY'
import subprocess
from pathlib import Path

from etl_craft.core.text import parse_env_file

values = parse_env_file(Path(".env.demo-users").read_text())
cli = [".state/cli/venv/bin/etl-craft", "--api", "http://localhost:8080", "--project", "support_insights"]
pipelines = ("SI_STEWARD_DS_AGENTS", "SI_STEWARD_DS_CUSTOMER_TYPES", "SI_STEWARD_DS_SUPPORT_AREAS",
             "SI_STEWARD_BUSINESS")


def run(*args: str, secret: str | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run([*cli, *args], input=secret, capture_output=True, text=True, check=False)


for prefix in ("DEMO_STEWARD_A", "DEMO_STEWARD_B", "S8D_STEWARD"):
    name, password = values.get(f"{prefix}_USERNAME"), values.get(f"{prefix}_PASSWORD")
    if not name or not password:
        continue
    added = run("account", "add", "--name", name, "--kind", "USER", "--role", "viewer",
                "--password-stdin", secret=password + "\n")
    if added.returncode and "already" not in added.stderr:
        raise SystemExit(f"{prefix}: account add failed: {added.stderr.strip()[-300:]}")
    grants = [("access", "grant", "--account", name, "--role", "CAN_VIEW", "--reason", "Demo project discovery")]
    grants += [("access", "grant", "--account", name, "--pipeline", p, "--role", "CAN_UPLOAD",
                "--reason", "Demo steward uploads") for p in pipelines]
    for grant in grants:
        done = run(*grant)
        if done.returncode and "already" not in done.stderr:
            raise SystemExit(f"{prefix}: {' '.join(grant[:2])} failed: {done.stderr.strip()[-300:]}")
    print(f"{prefix}: recreated with its recorded password and steward access")
PY
