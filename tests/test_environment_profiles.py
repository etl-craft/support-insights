"""The project accepts only explicit, isolated environment profiles."""

from pathlib import Path

import pytest
from etl_craft.cli import main
from etl_craft.config import load_config
from etl_craft.core.errors import ConfigurationError, ExitCode

ROOT = Path(__file__).parents[1]
CONNECTOR = ROOT / "project/craft-connector.yml"
PROFILES = ("dev", "sit", "uat", "prod")


@pytest.fixture(autouse=True)
def auto_restarts(monkeypatch):
    monkeypatch.setenv("ALLOWED_AUTO_RESTARTS", "NONE")


@pytest.mark.parametrize("role", ["controller", "agent", "ui"])
@pytest.mark.parametrize(
    ("value", "problem"),
    [
        (None, "no variable named ETL_CRAFT_PROFILE is set"),
        ("", "variable ETL_CRAFT_PROFILE is empty"),
        ("unknown", "selects unknown profile 'unknown'"),
    ],
)
def test_connector_refuses_invalid_selection(monkeypatch, capsys, role, value, problem):
    monkeypatch.delenv("ETL_CRAFT_API", raising=False)
    if value is None:
        monkeypatch.delenv("ETL_CRAFT_PROFILE", raising=False)
    else:
        monkeypatch.setenv("ETL_CRAFT_PROFILE", value)
    command = ["--config", str(CONNECTOR), role]
    if role == "agent":
        monkeypatch.setenv("ETL_CRAFT_TOKEN", "unused-test-token")
        command.extend(["--api", "http://localhost:9", "--pool", "warehouse"])
    assert main(command) == ExitCode.CONFIGURATION
    message = capsys.readouterr().err
    for part in ("Secrets.Profile", "ETL_CRAFT_PROFILE", problem, *PROFILES):
        assert part in message


@pytest.mark.parametrize("profile", PROFILES)
def test_selected_profile_resolves_connections_stores_and_catalog(monkeypatch, profile):
    monkeypatch.setenv("ETL_CRAFT_PROFILE", profile)
    db = "etl_craft" if profile == "prod" else f"etl_craft_{profile}"
    catalog = "support_insights" if profile == "prod" else f"support_insights_{profile}"
    suffix = "" if profile == "prod" else f"-{profile}"
    monkeypatch.setenv("ENGINE_JDBC_URL", "jdbc:postgresql://engine.example.test/fallback")
    monkeypatch.setenv(
        f"ENGINE_{profile.upper()}_JDBC_URL", f"jdbc:postgresql://engine.example.test/{db}"
    )
    monkeypatch.setenv("ENGINE_PASSWORD", "test-value")
    monkeypatch.setenv(f"WAREHOUSE_{profile.upper()}_SECRET", "test-value")
    config = load_config(CONNECTOR)
    assert config.deployment == "CONTROLLER_AGENTS"
    assert config.engine.name == config.warehouse.name == profile
    assert config.engine.jdbc_url.endswith(f"/{db}")
    assert config.engine.user == db
    assert config.engine.secret_var == "ENGINE_PASSWORD"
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
    store = config.object_stores[config.artifacts.profile]
    assert store.access_key_id == f"LAKE_{profile.upper()}_ACCESS_KEY_ID"
    assert store.secret_access_key == f"LAKE_{profile.upper()}_SECRET_ACCESS_KEY"
    assert config.email.from_address == f"etl-craft-{profile}@example.test"
    assert config.docs_site.show_code and config.docs_site.show_ddl
    assert config.cloning.enabled == (profile in {"sit", "prod"})
    assert config.retention.run_history_days == dict(zip(PROFILES, (3, 7, 14, 90)))[profile]
    assert (
        config.limits.task_timeout_seconds == dict(zip(PROFILES, (1800, 1200, 900, 600)))[profile]
    )


@pytest.mark.parametrize("profile", PROFILES)
def test_agent_bootstrap_needs_no_engine_or_object_store_credentials(monkeypatch, profile):
    monkeypatch.setenv("ETL_CRAFT_PROFILE", profile)
    monkeypatch.setenv(f"WAREHOUSE_{profile.upper()}_SECRET", "test-value")
    monkeypatch.delenv("ENGINE_JDBC_URL", raising=False)
    monkeypatch.delenv("ENGINE_PASSWORD", raising=False)
    monkeypatch.delenv("PRIVACY_HMAC", raising=False)
    config = load_config(CONNECTOR, agent=True)
    assert config.engine.name == "api-only"
    assert config.warehouse.name == profile
    if profile != "prod":
        assert config.warehouse.secret_var == f"WAREHOUSE_{profile.upper()}_SECRET"
    else:
        assert config.warehouse.auth_mode == "NONE"
    assert not config.object_stores
    assert config.artifacts.store is None
    assert config.logs.store is None
    monkeypatch.setenv("ENGINE_JDBC_URL", "jdbc:postgresql://engine.example.test/etl")
    with pytest.raises(ConfigurationError, match="ENGINE_PASSWORD"):
        load_config(CONNECTOR)



def test_source_secret_is_available_only_to_ingestion_agents():
    import yaml

    manifests = ROOT / "infra/kubernetes"
    secret = "etl-craft-source-credentials"
    pods = [
        doc
        for name in ("agents.yml", "roles.yml")
        for doc in yaml.safe_load_all((manifests / name).read_text())
        if doc and doc["kind"] == "Deployment"
    ]
    readers = []
    for pod in pods:
        for container in pod["spec"]["template"]["spec"]["containers"]:
            names = {entry.get("secretRef", {}).get("name") for entry in container.get("envFrom", [])}
            pool = pod["metadata"].get("labels", {}).get("pool")
            if pool in {"ingestion", "warehouse"}:
                assert names.isdisjoint({"etl-craft-engine", "etl-craft-provider"})
            if secret in names:
                readers.append(pool)
    assert readers and set(readers) == {"ingestion"}
    bootstrap = yaml.safe_load((ROOT / "infra/bootstrap/admin.yml").read_text())
    assert secret not in yaml.safe_dump(bootstrap)
