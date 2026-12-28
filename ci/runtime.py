"""Where the demo runs, for the acceptance scripts: the k3d cluster or a one-shot compose stack.

``SI_RUNTIME`` is ``k3d`` (the long-running Trino demo, the default) or ``compose`` (S8.L: one
sequential run per warehouse, infra/compose). ``SI_WAREHOUSE`` names the compose stack's
warehouse by its etl-craft key; k3d always runs ``trino_iceberg``. Every check reaches the demo
through these functions, so the same check runs on each.
"""

import json
import os
import re
import socket
import subprocess
import urllib.parse
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).parents[1]
RUNTIME = os.environ.get("SI_RUNTIME", "k3d")
WAREHOUSE = "trino_iceberg" if RUNTIME == "k3d" else os.environ.get("SI_WAREHOUSE", "")
COMPOSE = ["docker", "compose", "--project-directory", str(ROOT), "-f", str(ROOT / "infra/compose/compose.yml")]
K3D_SERVICES = {"generator": ["deploy/generator"], "controller": ["deploy/etl-craft-controller", "-c", "controller"]}
# The controller's image has the drivers; argv names the connection: the warehouse's or the Engine DB's.
QUERY = """
import decimal, json, sys
sys.path[:0] = ["/checks/tests", "/checks/ci"]
from pipeline_oracle import query_rows
if sys.argv[1] == "engine":
    from hosted import engine_connection as connect
else:
    from pipeline_oracle import warehouse_connection as connect
def plain(value):
    return int(value) if isinstance(value, decimal.Decimal) and value == int(value) else str(value)
with connect() as connection:
    print(json.dumps(query_rows(connection, sys.stdin.read()), default=plain))
"""
COMPOSE_WAREHOUSES = ("postgres", "duckdb", "snowflake_iceberg", "databricks_iceberg")

if RUNTIME not in ("k3d", "compose"):
    raise SystemExit(f"SI_RUNTIME={RUNTIME!r}; expected k3d or compose")
if RUNTIME == "compose" and WAREHOUSE not in COMPOSE_WAREHOUSES:
    raise SystemExit(f"SI_WAREHOUSE={WAREHOUSE!r}; expected {', '.join(COMPOSE_WAREHOUSES)} for the compose stack")
# DuckDB keeps one information schema for every attached database, not one in each.
INFORMATION_SCHEMA = "information_schema" if WAREHOUSE == "duckdb" else "support_insights.information_schema"
# etl-craft copies its audit tables into the warehouse, except on a cloud platform, which shares the
# Engine DB's own (ci/hosted.py). There the checks read them from the Engine DB.
CLOUD = WAREHOUSE in ("snowflake_iceberg", "databricks_iceberg")
AUDIT = "etl_craft" if CLOUD else "support_insights.aud_mirror"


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
    """Rows of one query in the demo's warehouse, as dicts with lowercase column names."""
    if WAREHOUSE == "trino_iceberg":
        done = subprocess.run(
            ["kubectl", "exec", "deploy/trino", "--", "trino", "--output-format=JSON", "--execute", sql],
            capture_output=True, text=True,
        )
    else:
        done = run_in("controller", ["python", "-c", QUERY, "warehouse"], stdin=sql)
    if done.returncode:
        raise CheckFailed(f"{WAREHOUSE} refused {sql!r}: {done.stderr.strip()[-400:]}")
    if WAREHOUSE == "trino_iceberg":
        return [json.loads(line) for line in done.stdout.splitlines() if line.strip()]
    return json.loads(done.stdout)


def audit(sql: str) -> list[dict]:
    """Rows of one query on the audit tables, which it names in the schema ``AUDIT``."""
    if not CLOUD:
        return warehouse(sql)
    done = run_in("controller", ["python", "-c", QUERY, "engine"], stdin=sql)
    if done.returncode:
        raise CheckFailed(f"the Engine DB refused {sql!r}: {done.stderr.strip()[-400:]}")
    return json.loads(done.stdout)


def at(moment: datetime | str, *, in_audit: bool = False) -> str:
    """A UTC timestamp literal the demo's warehouse reads, or the audit tables' database."""
    when = datetime.fromisoformat(moment) if isinstance(moment, str) else moment
    stamp = f"{when.astimezone(UTC):%Y-%m-%d %H:%M:%S.%f}"
    if in_audit and CLOUD:
        return f"TIMESTAMPTZ '{stamp}+00'"
    if WAREHOUSE == "snowflake_iceberg":  # It reads no zone name.
        return f"CAST('{stamp} +00:00' AS TIMESTAMP_TZ)"
    return f"TIMESTAMP '{stamp} UTC'"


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


def set_service(name: str, up: bool) -> None:
    """Stop one of the demo's servers, or bring it back and wait until it serves."""
    if RUNTIME == "compose":
        subprocess.run([*COMPOSE, "up" if up else "stop", *(["-d", "--wait"] if up else []), name],
                       check=True, capture_output=True)
        return
    subprocess.run(["kubectl", "scale", f"deploy/{name}", f"--replicas={int(up)}"], check=True, capture_output=True)
    if up:
        subprocess.run(["kubectl", "rollout", "status", f"deploy/{name}", "--timeout=300s"], check=True, capture_output=True)
        return
    subprocess.run(["kubectl", "wait", "--for=delete", "pod", "-l", f"app={name}", "--timeout=300s"],
                   check=True, capture_output=True)


def set_warehouse(up: bool) -> None:
    """Take the warehouse away from etl-craft, or give it back.

    Nobody can stop a cloud warehouse. There etl-craft's containers lose their route out of the stack's
    own network instead, except the one to a hosted Engine DB.
    """
    if not CLOUD:
        set_service("trino" if RUNTIME == "k3d" else "warehouse", up)
        return
    engine = urllib.parse.urlsplit(os.environ.get("SI_ENGINE_URL", "")).hostname
    addresses = {found[4][0] for found in socket.getaddrinfo(engine, None, socket.AF_INET)} if engine else ()
    services = subprocess.run([*COMPOSE, "ps", "--services"], capture_output=True, text=True, check=True).stdout.split()
    for service in services:
        if service not in ("controller", "ui") and not service.startswith("agent-"):
            continue
        container = _compose_container(service)
        gateway = subprocess.run(["docker", "inspect", "--format", "{{range .NetworkSettings.Networks}}{{.Gateway}}{{end}}",
                                  container], capture_output=True, text=True, check=True).stdout.strip()
        changes = ([f"replace default via {gateway}"] if up else
                   [*(f"replace {address}/32 via {gateway}" for address in sorted(addresses)), "del default"])
        for change in changes:
            # The proxy's image is there already, and it has `ip`.
            subprocess.run(["docker", "run", "--rm", "--network", f"container:{container}", "--cap-add", "NET_ADMIN",
                            "--entrypoint", "ip", "nginx:stable-alpine", "route", *change.split()],
                           capture_output=True, text=True, check=True)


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
