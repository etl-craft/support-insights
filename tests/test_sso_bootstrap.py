"""The SSO bootstrap publishes an operator-owned connector without changing it."""

import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import yaml

ROOT = Path(__file__).parents[1]


class BrowserSsoBootstrap(unittest.TestCase):
    def test_browser_redirect_secret_and_shared_ingress_are_repeatable(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            state = root / ".state"
            state.mkdir()
            (state / "sso-domain.txt").write_text("https://demo.example.test")
            project = root / "project"
            project.mkdir()
            connector = project / "craft-connector.yml"
            original = """Secrets:
  Source_type: ENVIRONMENT
Docs_site:
  External_url: https://demo.example.test
Auth:
  Oidc_issuer: https://demo.example.test/dex
  Oidc_client_id: etl-craft
  Oidc_bind_by_email: true
  Browser_state_secret: BROWSER_STATE_SECRET
"""
            connector.write_text(original)
            binary = root / "bin"
            binary.mkdir()
            kubectl_stub = (
                "#!/bin/sh\n"
                'case " $* " in *" - "*|*" /dev/stdin "*) cat >/dev/null ;; esac\n'
            )
            uv_stub = (
                "#!/bin/sh\n"
                'case " $* " in *" bcrypt "*) printf \'test-password-hash\\n\'; exit 0 ;; esac\n'
                'while [ "$#" -gt 0 ]; do\n'
                '  if [ "$1" = python ]; then shift; exec "' + sys.executable + '" "$@"; fi\n'
                "  shift\n"
                "done\n"
            )
            for name, body in (("kubectl", kubectl_stub), ("uv", uv_stub)):
                path = binary / name
                path.write_text(body)
                path.chmod(0o700)
            env = {**os.environ, "PATH": str(binary) + os.pathsep + os.environ["PATH"]}
            def bootstrap():
                subprocess.run(["sh", str(ROOT / "infra/bootstrap/sso.sh")], cwd=root,
                               env=env, check=True, stdin=subprocess.DEVNULL,
                               capture_output=True, timeout=30)
            bootstrap()
            dex = yaml.safe_load((state / "dex.yaml").read_text())
            client = dex["staticClients"][0]
            self.assertIn("/device/callback", client["redirectURIs"])
            self.assertIn("https://demo.example.test/ui/signin/callback", client["redirectURIs"])
            self.assertTrue(client["public"])
            key = state / "browser-state-secret"
            self.assertGreaterEqual(key.stat().st_size, 32)
            self.assertEqual(key.stat().st_mode & 0o777, 0o600)
            self.assertEqual(connector.read_text(), original)
            key_before = key.read_bytes()
            self.assertEqual((root / ".env.demo-users").stat().st_mode & 0o777, 0o600)
            ingress = yaml.safe_load((state / "sso-ingress.yml").read_text())
            self.assertEqual(ingress["spec"]["rules"][0]["host"], "demo.example.test")
            self.assertEqual({p["path"] for p in ingress["spec"]["rules"][0]["http"]["paths"]}, {"/", "/dex"})
            bootstrap()
            self.assertEqual(key.read_bytes(), key_before)
            self.assertEqual(connector.read_text(), original)
