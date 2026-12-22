"""Probe targets and prerequisites in the rendered infrastructure."""

import shutil
import subprocess
import unittest

import yaml


def deployment(documents, name):
    return next(
        doc["spec"]["template"]["spec"]
        for doc in documents
        if doc["kind"] == "Deployment" and doc["metadata"]["name"] == name
    )


@unittest.skipUnless(shutil.which("kubectl"), "kubectl required for manifest rendering")
class BootstrapProbes(unittest.TestCase):
    def render(self, mode):
        result = subprocess.check_output(
            ["sh", "infra/bootstrap/render.sh", "0.9.0a2", mode], text=True
        )
        return list(yaml.safe_load_all(result))

    def test_rest_service_is_available_to_trino_before_table_probes(self):
        bootstrap = deployment(self.render("services"), "iceberg-rest")["containers"][0]
        self.assertNotIn("livenessProbe", bootstrap)
        self.assertNotIn("readinessProbe", bootstrap)
        deployed = deployment(self.render("all"), "iceberg-rest")["containers"][0]
        for name in ("livenessProbe", "readinessProbe"):
            self.assertEqual(
                deployed[name]["httpGet"]["path"],
                "/v1/namespaces/lnd/tables/gamma_object_events",
            )

    def test_rest_catalog_restarts_at_once_when_its_heap_fills(self):
        container = deployment(self.render("all"), "iceberg-rest")["containers"][0]
        options = next(e["value"] for e in container["env"] if e["name"] == "JAVA_TOOL_OPTIONS")
        self.assertIn("-XX:+ExitOnOutOfMemoryError", options.split())
        self.assertIn("-Xmx512m", options.split())
        self.assertEqual(container["resources"]["limits"]["memory"], "768Mi")

    def test_each_agent_waits_for_tls_verified_readiness(self):
        final = self.render("all")
        for name in ("agent-ingestion-01", "agent-warehouse-01"):
            gate = deployment(final, name)["initContainers"][0]
            self.assertEqual(gate["image"], "support-insights-project:0.9.0a2")
            self.assertIn("https://traefik.kube-system.svc/health/ready", gate["args"][0])
            self.assertIn("ssl.create_default_context", gate["args"][0])
            self.assertEqual(gate["volumeMounts"][0]["name"], "ca")

    def test_controller_and_ui_split_liveness_and_readiness_probes(self):
        final = self.render("all")
        for name in ("etl-craft-controller", "etl-craft-ui"):
            container = deployment(final, name)["containers"][0]
            self.assertEqual(container["livenessProbe"]["httpGet"]["path"], "/health/live")
            self.assertEqual(container["readinessProbe"]["httpGet"]["path"], "/health/ready")
