"""The configuration CI keeps its boundaries: no secrets on pull requests, one exact package version."""

import re
import shutil
import subprocess
import unittest
from pathlib import Path

ROOT = Path(__file__).parents[1]
WORKFLOWS = ROOT / ".github" / "workflows"


def text(name):
    return (WORKFLOWS / name).read_text()


def triggers(name):
    return re.search(r"(?m)^on:[^\n]*\n(?:[ \t]+[^\n]*\n)*", text(name)).group(0)


class ConfigurationCi(unittest.TestCase):
    def test_validate_runs_on_pull_requests_without_any_secret(self):
        validate = text("validate.yml")
        self.assertIn("pull_request:", validate)
        self.assertNotIn("secrets.", validate)
        self.assertNotIn("self-hosted", validate)
        self.assertNotIn("environment:", validate)
        self.assertNotIn("pull_request_target", triggers("validate.yml"))

    def test_deploy_never_runs_on_pull_requests_and_needs_a_reviewed_environment(self):
        deploy = text("deploy.yml")
        self.assertNotIn("pull_request", triggers("deploy.yml"))
        self.assertIn("branches: [main]", triggers("deploy.yml"))
        self.assertIn("schedule:", triggers("deploy.yml"))
        self.assertIn("runs-on: [self-hosted, support-insights]", deploy)
        self.assertIn("environment: production", deploy)

    def test_deploy_uses_only_the_developer_secret(self):
        deploy = text("deploy.yml")
        used = set(re.findall(r"secrets\.([A-Z0-9_]+)", deploy, re.IGNORECASE))
        self.assertEqual(used, {"ETL_CRAFT_DEVELOPER_TOKEN"})
        self.assertEqual(len(re.findall(r"\bsecrets\b", deploy, re.IGNORECASE)), 1)

    def test_no_self_hosted_workflow_runs_on_pull_requests(self):
        for workflow in sorted(WORKFLOWS.iterdir()):
            if workflow.suffix in {".yml", ".yaml"} and "self-hosted" in workflow.read_text():
                self.assertNotIn("pull_request", triggers(workflow.name), workflow.name)

    def test_local_validation_plans_deploys_and_validates_in_order(self):
        script = (ROOT / "ci" / "validate.sh").read_text()
        commands = ["alert-channel set", "deploy --plan\n", "deploy\n", "validate\n"]
        positions = [script.index(command) for command in commands]
        self.assertEqual(positions, sorted(positions))

    def test_deploy_runs_its_steps_in_order(self):
        deploy = text("deploy.yml")
        verbs = [
            "deploy --plan --project-dir project",
            "deploy --project-dir project",
            "validate",
            "lineage --re-parse",
            "generate-docs --with-warehouse",
            "run --pipeline-code SI_REFERENCE",
        ]
        positions = [deploy.index(f"craft {verb}") for verb in verbs]
        self.assertEqual(positions, sorted(positions))

    def test_removed_package_interfaces_are_absent(self):
        forbidden = ("EMAIL" + "_ALERT", "config" + " apply", "bundle" + " publish", "seed" + " apply")
        paths = subprocess.check_output(
            ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"], cwd=ROOT
        ).decode().split("\0")
        matches = []
        for path in sorted(set(paths) - {"", "CHANGELOG.md"}):
            file = ROOT / path
            if file.is_file():
                contents = file.read_bytes().lower()
                matches.extend((path, term) for term in forbidden if term.lower().encode() in contents)
        self.assertEqual(matches, [])

    def test_every_action_is_pinned_to_a_commit(self):
        for name in ("validate.yml", "deploy.yml"):
            for use in re.findall(r"uses: (\S+)", text(name)):
                self.assertRegex(use, r"@[0-9a-f]{40}$", f"{name}: {use}")

    def test_bootstrap_selects_the_project_after_registering_it(self):
        bootstrap = (ROOT / "infra/bootstrap/up.sh").read_text()
        generate = bootstrap.index('sed "/^  Project:/d" /project/craft-connector.yml')
        commands = [
            'bootstrap_admin="$admin --config /project/bootstrap.yml"',
            "$bootstrap_admin setup",
            "$bootstrap_admin --yes project add",
            "sh infra/bootstrap/enroll.sh",
        ]
        positions = [generate, *(bootstrap.index(command) for command in commands)]
        self.assertEqual(positions, sorted(positions))

    def test_deploy_shares_one_resolved_version(self):
        deploy = text("deploy.yml")
        self.assertEqual(deploy.count("ci/pypi-version.py"), 1)
        self.assertIn('update.sh "$version"', deploy)
        self.assertIn('install.sh "$RUNNER_TEMP/etl-craft" "$version"', deploy)
        self.assertIn('ETL_CRAFT_VERSION=$version', deploy)

    @unittest.skipUnless(shutil.which("kubectl"), "kubectl required for manifest rendering")
    def test_cluster_role_images_share_the_rendered_version(self):
        rendered = subprocess.check_output(
            ["sh", "infra/bootstrap/render.sh", "0.9.0a2", "all"], cwd=ROOT, text=True,
        )
        images = set(re.findall(r"image: (support-insights-[^\s]+)", rendered))
        self.assertEqual(images, {
            f"support-insights-{role}:0.9.0a2"
            for role in ("project", "ui", "ingestion", "generator")
        })

    def test_the_local_warehouse_creates_every_schema_the_deployment_does(self):
        schemas = lambda path: set(re.findall(r"CREATE SCHEMA IF NOT EXISTS (?:support_insights\.)?(\w+)", path.read_text()))
        self.assertEqual(
            schemas(ROOT / "ci" / "warehouse.sql"), schemas(ROOT / "infra" / "bootstrap" / "warehouse.sql")
        )

    def test_the_ci_connector_reaches_no_remote_system(self):
        connector = (ROOT / "ci" / "craft-connector.yml").read_text()
        self.assertIn("jdbc:duckdb:", connector)
        self.assertIn("jdbc:sqlite:", connector)
        self.assertNotRegex(connector, r"(?i)(trino|s3://|minio|postgres|\bSecret:)")

class DeploymentUpdate(unittest.TestCase):
    def run_update(self, old, new, *flags, host_version=None, migration_exit=17):
        import os
        import tempfile

        with tempfile.TemporaryDirectory() as temporary:
            folder = Path(temporary)
            for filename in ("build.sh", "import.sh", "render.sh", "update.sh"):
                target = folder / "infra" / "bootstrap" / filename
                target.parent.mkdir(parents=True, exist_ok=True)
                if filename == "update.sh":
                    target.write_text((ROOT / "infra" / "bootstrap" / filename).read_text())
                else:
                    target.write_text(f"echo {filename} >> \"$CALLS\"\n")
            kubectl = folder / "kubectl"
            kubectl.write_text(
                '#!/bin/sh\n'
                'echo "$*" >> "$CALLS"\n'
                'case "$1 $2" in\n'
                '  "get deployment") echo "support-insights-ui:$OLD" ;;\n'
                '  "get deployments") echo \'{"items":[{"metadata":{"name":"etl-craft-ui"},"spec":{"replicas":2}}]}\' ;;\n'
                '  "exec craft-admin") exit "$MIGRATION_EXIT" ;;\n'
                'esac\n'
            )
            kubectl.chmod(0o755)
            installer = folder / "ci/install.sh"
            installer.parent.mkdir()
            installer.write_text(
                '#!/bin/sh\nprintf "install CLI %s %s\\n" "$SI_SHARED_CLI" "$2" >> "$CALLS"\n'
            )
            installer.chmod(0o755)
            if host_version:
                host_cli = folder / ".state/cli/venv/bin/etl-craft"
                host_cli.parent.mkdir(parents=True)
                host_cli.write_text(f"#!/bin/sh\necho etl-craft {host_version}\n")
                host_cli.chmod(0o755)
            calls = folder / "calls"
            result = subprocess.run(
                ["sh", "infra/bootstrap/update.sh", new, *flags], cwd=folder, text=True,
                capture_output=True,
                env=os.environ | {
                    "PATH": f"{folder}:{os.environ['PATH']}",
                    "CALLS": str(calls),
                    "OLD": old,
                    "MIGRATION_EXIT": str(migration_exit),
                },
            )
            return result, calls.read_text()

    def test_version_change_dry_run_shows_the_update_steps(self):
        result, calls = self.run_update("0.9.0a2", "0.9.0a3", "--dry-run")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("0.9.0a2 -> 0.9.0a3: build, import, migrate, apply and roll", result.stdout)
        self.assertNotIn("build.sh", calls)

    def test_same_version_applies_manifests_without_building_or_rolling_images(self):
        result, calls = self.run_update("0.9.0a2", "0.9.0a2", host_version="0.9.0a2")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("apply -f -", calls)
        self.assertNotIn("build.sh", calls)
        self.assertNotIn("scale deployment", calls)
        self.assertNotIn("install CLI", calls)

    @unittest.skipUnless(shutil.which("jq"), "jq required for migration preflight")
    def test_upgrade_installs_shared_cli_after_workloads_roll(self):
        result, calls = self.run_update("0.9.0a3", "0.9.0a4", migration_exit=0)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertLess(calls.index("apply -f -"), calls.index("install CLI 1 0.9.0a4"))
        self.assertLess(
            calls.index("scale deployment/etl-craft-ui --replicas=2"),
            calls.index("install CLI 1 0.9.0a4"),
        )

    def test_same_version_repairs_a_stale_host_cli(self):
        result, calls = self.run_update("0.9.0a4", "0.9.0a4", host_version="0.9.0a3")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("install CLI 1 0.9.0a4", calls)
        self.assertNotIn("scale deployment", calls)

    @unittest.skipUnless(shutil.which("jq"), "jq required for migration preflight")
    def test_refused_migration_keeps_old_replicas_and_reports_a_defect(self):
        result, calls = self.run_update("0.9.0a2", "0.9.0a3")
        self.assertEqual(result.returncode, 1)
        self.assertIn("0.9.0a2 -> 0.9.0a3: Engine DB migration refused", result.stderr)
        self.assertIn("this is an etl-craft defect", result.stderr)
        self.assertNotIn("--fresh", result.stderr)
        self.assertIn("scale deployment/etl-craft-ui --replicas=2", calls)
        self.assertNotIn("delete deployment", calls)
        self.assertNotIn("install CLI", calls)


if __name__ == "__main__":
    unittest.main()
