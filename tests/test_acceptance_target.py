"""A PROD acceptance invocation refuses writes before any check runs."""

import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[1]


@pytest.mark.parametrize("target", [[], ["--target", "prod"]])
@pytest.mark.parametrize("check", ["s8f-recovery", "s8f-window", "s8f-outage", "s8f-next-run", "s8f-incremental"])
def test_prod_refuses_mutating_checks(tmp_path, target, check):
    results = tmp_path / "results"
    response = subprocess.run(
        [
            sys.executable,
            str(ROOT / "ci/acceptance.py"),
            str(results),
            "--since",
            "2026-12-04T00:00:00Z",
            *target,
            "--check",
            check,
        ],
        env={"PATH": str(tmp_path)},
        capture_output=True,
        text=True,
        check=False,
        timeout=5,
    )
    assert response.returncode == 2
    for value in ("PROD", check, "read-only", "disposable"):
        assert value in response.stderr
    assert not results.exists()


def test_disposable_workflow_preserves_the_resident_cluster():
    workflow = (ROOT / ".github/workflows/e2e.yml").read_text()
    assert workflow.index("k3d cluster list") < workflow.index("sh ci/e2e-bootstrap.sh")
    assert "steps.fresh.outputs.owned == 'true'" in workflow
    assert "steps.fresh.outcome == 'success'" in workflow
    assert "--target disposable" in workflow
