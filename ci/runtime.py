"""Where the demo runs, for the acceptance scripts: the k3d cluster or a one-shot compose stack.

``SI_RUNTIME`` is ``k3d`` (the long-running Trino demo, the default) or ``compose`` (S8.L: one
sequential run per warehouse, infra/compose). ``SI_WAREHOUSE`` names the compose stack's
warehouse: ``postgres`` or ``duckdb``; k3d always runs ``trino_iceberg``. Every check reaches the
demo through these functions, so the same check runs on each.
"""

import json
import os
import re
import subprocess
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).parents[1]
RUNTIME = os.environ.get("SI_RUNTIME", "k3d")
WAREHOUSE = "trino_iceberg" if RUNTIME == "k3d" else os.environ.get("SI_WAREHOUSE", "")
COMPOSE = ["docker", "compose", "--project-directory", str(ROOT), "-f", str(ROOT / "infra/compose/compose.yml")]
K3D_SERVICES = {"generator": ["deploy/generator"], "controller": ["deploy/etl-craft-controller", "-c", "controller"]}
DUCKDB_FILE = "/warehouse/warehouse.duckdb"
DUCKDB_QUERY = """
import json, sys, time
import duckdb
deadline = time.monotonic() + 300
while True:
    try:
        connection = duckdb.connect(sys.argv[1], read_only=True)
        break
    except duckdb.IOException as error:
        # etl-craft's tasks hold the file's single writer lock while they run; wait for a gap.
        if "lock" not in str(error).lower() or time.monotonic() > deadline:
            raise
        time.sleep(1)
cursor = connection.execute(sys.argv[2])
columns = [column[0] for column in cursor.description]
print(json.dumps([dict(zip(columns, row)) for row in cursor.fetchall()], default=str))
"""

if RUNTIME not in ("k3d", "compose"):
    raise SystemExit(f"SI_RUNTIME={RUNTIME!r}; expected k3d or compose")
if RUNTIME == "compose" and WAREHOUSE not in ("postgres", "duckdb"):
    raise SystemExit(f"SI_WAREHOUSE={WAREHOUSE!r}; expected postgres or duckdb for the compose stack")


class CheckFailed(Exception):
    """A check found the demo different from what it expects; the message says how."""


def run_in(target: str, argv: list[str], *, stdin: str | None = None) -> subprocess.CompletedProcess:
    """Run ``argv`` in a service (``generator``, ``controller``) or an attempt's host."""
    if RUNTIME == "k3d":
        command = ["kubectl", "exec", *(["-i"] if stdin is not None else []),
                   *K3D_SERVICES.get(target, [target]), "--", *argv]
    else:
        command = [*COMPOSE, "exec", "-T", target, *argv]
    return subprocess.run(command, input=stdin, capture_output=True, text=True, check=False)


def warehouse(sql: str) -> list[dict]:
    """Rows of one statement in the demo's warehouse, as dicts with lowercase column names."""
    reads = re.match(r"\s*(SELECT|WITH)\b", sql, re.IGNORECASE)
    if WAREHOUSE == "trino_iceberg":
        done = subprocess.run(
            ["kubectl", "exec", "deploy/trino", "--", "trino", "--output-format=JSON", "--execute", sql],
            capture_output=True, text=True,
        )
        rows = done.stdout
    elif WAREHOUSE == "postgres":
        statement = f"SELECT coalesce(json_agg(q), '[]'::json) FROM ({sql}) q" if reads else sql
        done = run_in("warehouse", ["psql", "-X", "-q", "-At", "-v", "ON_ERROR_STOP=1",
                                    "-U", "etl_craft", "-d", "warehouse", "-c", statement])
        rows = done.stdout if reads else ""
    else:
        if not reads:
            raise CheckFailed(f"DuckDB: {sql!r} writes; the checks only read the file etl-craft writes")
        done = run_in("controller", ["python", "-c", DUCKDB_QUERY, DUCKDB_FILE, sql])
        rows = done.stdout
    if done.returncode:
        raise CheckFailed(f"{WAREHOUSE} refused {sql!r}: {done.stderr.strip()[-400:]}")
    text = rows.strip()
    if WAREHOUSE == "trino_iceberg":
        return [json.loads(line) for line in text.splitlines() if line.strip()]
    return json.loads(text) if text else []


def _compose_container(service: str) -> str:
    found = subprocess.run([*COMPOSE, "ps", "-q", service], capture_output=True, text=True, check=True)
    if not found.stdout.strip():
        raise CheckFailed(f"compose service {service}: no running container")
    return found.stdout.strip()


def kill_host(host: str) -> None:
    """``kill -9`` an agent's process; the platform restarts it, as it would a crashed node."""
    if RUNTIME == "compose":
        subprocess.run(["docker", "kill", "--signal", "KILL", _compose_container(host)],
                       check=True, capture_output=True)
        subprocess.run([*COMPOSE, "start", host], check=True, capture_output=True)
        return
    # A container's PID 1 ignores signals sent from inside it: kill it from its k3d node.
    spec = json.loads(subprocess.run(["kubectl", "get", "pod", host, "-o", "json"],
                                     check=True, capture_output=True, text=True).stdout)
    node, container = spec["spec"]["nodeName"], spec["status"]["containerStatuses"][0]["containerID"].split("//")[1]
    pid = subprocess.run(["docker", "exec", node, "crictl", "inspect", "--output", "go-template",
                          "--template", "{{.info.pid}}", container], check=True, capture_output=True, text=True).stdout.strip()
    subprocess.run(["docker", "exec", node, "kill", "-9", pid], check=True, capture_output=True)


def set_mongodb(up: bool) -> None:
    """Stop the Alpha source, or bring it back and wait until it serves."""
    if RUNTIME == "compose":
        subprocess.run([*COMPOSE, "up" if up else "stop", *(["-d", "--wait"] if up else []), "mongodb"],
                       check=True, capture_output=True)
        return
    subprocess.run(["kubectl", "scale", "deploy/mongodb", f"--replicas={int(up)}"], check=True, capture_output=True)
    if up:
        subprocess.run(["kubectl", "rollout", "status", "deploy/mongodb", "--timeout=300s"], check=True, capture_output=True)
        return
    subprocess.run(["kubectl", "wait", "--for=delete", "pod", "-l", "app=mongodb", "--timeout=300s"],
                   check=True, capture_output=True)


def memory_peak(host: str) -> int:
    """The peak memory of an agent's container, from its own cgroup."""
    done = run_in(host, ["cat", "/sys/fs/cgroup/memory.peak"])
    if done.returncode:
        raise CheckFailed(f"{host}: cannot read memory.peak: {done.stderr.strip()[-200:]}")
    return int(done.stdout)


def stack_mib() -> int:
    """The memory every container of the demo uses now, in MiB."""
    if RUNTIME == "k3d":
        top = subprocess.run(["kubectl", "top", "pod", "--no-headers"], check=True, capture_output=True, text=True).stdout
        return sum(int(line.split()[2].removesuffix("Mi")) for line in top.splitlines())
    ids = subprocess.run([*COMPOSE, "ps", "-q"], check=True, capture_output=True, text=True).stdout.split()
    usage = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", *ids],
                           check=True, capture_output=True, text=True).stdout
    units = {"B": 1 / 2**20, "KiB": 1 / 1024, "MiB": 1, "GiB": 1024}
    total = 0.0
    for line in usage.splitlines():
        amount, unit = re.fullmatch(r"([\d.]+)(\w+)", line.split("/")[0].strip()).groups()
        total += float(amount) * units[unit]
    return round(total)


def agent_pools() -> Counter:
    """Running agents by pool, from the platform's own list of agent deployments."""
    pools: Counter = Counter()
    if RUNTIME == "k3d":
        found = subprocess.run(["kubectl", "get", "deploy", "-o", "json"], capture_output=True, text=True, check=True)
        for item in json.loads(found.stdout)["items"]:
            if (match := re.fullmatch(r"agent-([a-z]+)-\d+", item["metadata"]["name"])) and item["spec"].get("replicas"):
                pools[match[1]] += 1
        return pools
    found = subprocess.run([*COMPOSE, "ps", "--format", "{{.Service}}"], capture_output=True, text=True, check=True)
    for service in found.stdout.split():
        if match := re.fullmatch(r"agent-([a-z]+)-\d+", service):
            pools[match[1]] += 1
    return pools


def role_images() -> tuple[str, set[str]]:
    """The UI's pinned version and the image of every etl-craft role container."""
    if RUNTIME == "k3d":
        pinned = subprocess.check_output(
            ["kubectl", "get", "deployment", "etl-craft-ui", "-o", "jsonpath={.spec.template.spec.containers[0].image}"],
            text=True,
        ).strip().rsplit(":", 1)[1]
        found = subprocess.run(["kubectl", "get", "pods", "-o", "json"], capture_output=True, text=True, check=True)
        images = {container["image"] for pod in json.loads(found.stdout)["items"]
                  if pod["status"].get("phase") == "Running" for container in pod["spec"]["containers"]}
        return pinned, {image for image in images if image.startswith("support-insights-")}
    found = subprocess.run([*COMPOSE, "ps", "--format", "{{.Service}} {{.Image}}"],
                           capture_output=True, text=True, check=True)
    services = dict(line.split() for line in found.stdout.splitlines())
    images = {image for image in services.values() if image.startswith("support-insights-")}
    return services["ui"].rsplit(":", 1)[1], images
