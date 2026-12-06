"""The run-control checks start, hold and stop runs, so a PROD invocation refuses them."""

import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[1]


@pytest.mark.parametrize("target", [[], ["--target", "prod"]])
def test_prod_refuses_run_control_checks(tmp_path, target):
    results = tmp_path / "results"
    response = subprocess.run(
        [sys.executable, str(ROOT / "ci/operations_checks.py"), str(results), *target],
        env={"PATH": str(tmp_path)},
        capture_output=True,
        text=True,
        check=False,
        timeout=5,
    )
    assert response.returncode == 2
    for value in ("PROD", "--target disposable"):
        assert value in response.stderr
    assert not results.exists()
