"""The project accepts only explicit, isolated environment profiles."""

import os
import subprocess
import sys
from pathlib import Path

import pytest
from etl_craft.config import load_config
from etl_craft.core.errors import ConfigurationError

ROOT = Path(__file__).parents[1]
CONNECTOR = ROOT / "project/craft-connector.yml"
GUARD = ROOT / "project/require-profile.sh"
RENDER = ROOT / "infra/bootstrap/render-profile.py"
PROFILES = ("dev", "sit", "uat", "prod")


@pytest.mark.parametrize("value", [None, "", "unknown"])
def test_profile_guard_and_connector_refuse_invalid_selection(monkeypatch, value):
    if value is None:
        monkeypatch.delenv("ETL_CRAFT_PROFILE", raising=False)
    else:
        monkeypatch.setenv("ETL_CRAFT_PROFILE", value)
    for command in (
        ["sh", str(GUARD), sys.executable, "-c", "print('started')"],
        [sys.executable, str(RENDER)],
    ):
        result = subprocess.run(command, text=True, capture_output=True, check=False)
        assert result.returncode == 3
        assert result.stdout == ""
        assert "Traceback" not in result.stderr
        for part in ("ETL_CRAFT_PROFILE", *PROFILES):
            assert part in result.stderr
    with pytest.raises(ConfigurationError) as failure:
        load_config(CONNECTOR)
    assert "Profile" in str(failure.value) or "no profile" in str(failure.value)


@pytest.mark.parametrize("profile", PROFILES)
def test_selected_profile_resolves_connections_stores_and_catalog(monkeypatch, tmp_path, profile):
    monkeypatch.setenv("ETL_CRAFT_PROFILE", profile)
    for setting in ("ENGINE_SECRET", "WAREHOUSE_SECRET"):
        monkeypatch.setenv(setting, "common-test-value")
        monkeypatch.setenv(setting.replace("_SECRET", f"_{profile.upper()}_SECRET"), "test-value")

    rendered = subprocess.check_output([sys.executable, str(RENDER)], text=True)
    configuration = tmp_path / "craft-connector.yml"
    configuration.write_text(rendered)
    config = load_config(configuration)
    db = "etl_craft" if profile == "prod" else f"etl_craft_{profile}"
    catalog = "warehouse" if profile == "prod" else f"warehouse_{profile}"
    suffix = "" if profile == "prod" else f"-{profile}"
    assert config.engine.name == config.warehouse.name == profile
    assert config.engine.jdbc_url.endswith(f"/{db}")
    assert config.engine.user == db
    assert config.engine.secret_var == f"ENGINE_{profile.upper()}_SECRET"
    assert f"/{catalog}/aud_mirror" in config.warehouse.jdbc_url
    if profile == "prod":
        assert config.warehouse.user == "etl_craft"
        assert config.warehouse.auth_mode == "NONE"
    else:
        assert config.warehouse.user == f"si_{profile}"
        assert config.warehouse.auth_mode == "PASSWORD"
        assert config.warehouse.secret_var == f"WAREHOUSE_{profile.upper()}_SECRET"
    assert config.artifacts.store == f"s3://bundles/support-insights{suffix}"
    assert config.logs.store == f"s3://logs/support-insights{suffix}"
    assert config.artifacts.profile == config.logs.profile == f"lake-{profile}"
    assert config.email.from_address == f"etl-craft-{profile}@example.test"
    assert config.docs_site.show_definition
    assert config.cloning.enabled == (profile in {"sit", "prod"})
    assert config.retention.run_history_days == dict(zip(PROFILES, (3, 7, 14, 90)))[profile]
    assert (
        config.limits.task_timeout_seconds == dict(zip(PROFILES, (1800, 1200, 900, 600)))[profile]
    )

    recipient = subprocess.check_output(
        [sys.executable, str(RENDER), "--alert-recipient"],
        text=True,
        env=os.environ,
    ).strip()
    assert recipient == ("on-call@example.test" if profile == "prod" else "dev-team@example.test")


@pytest.mark.parametrize("profile", PROFILES)
def test_agent_bootstrap_needs_no_engine_or_object_store_credentials(
    monkeypatch, tmp_path, profile
):
    monkeypatch.setenv("ETL_CRAFT_PROFILE", profile)
    monkeypatch.setenv(f"WAREHOUSE_{profile.upper()}_SECRET", "test-value")
    configuration = tmp_path / "agent.yml"
    configuration.write_text(
        subprocess.check_output([sys.executable, str(RENDER), "agent"], text=True)
    )
    config = load_config(configuration, agent=True)
    assert config.project == "support_insights"
    assert config.engine.name == "api-only"
    assert config.warehouse.name == profile
    if profile != "prod":
        assert config.warehouse.secret_var == f"WAREHOUSE_{profile.upper()}_SECRET"
    else:
        assert config.warehouse.auth_mode == "NONE"
    assert not config.object_stores
