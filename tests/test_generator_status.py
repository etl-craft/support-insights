import asyncio
import atexit
import json
import os
import shutil
import sqlite3
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock

if "ORCH_LOG_DIR" not in os.environ:
    _log_dir = tempfile.mkdtemp(prefix="si-orch-logs-")
    os.environ["ORCH_LOG_DIR"] = _log_dir
    atexit.register(shutil.rmtree, _log_dir, ignore_errors=True)

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "infra/entrypoint"))
import data_generator_orchestrator


class GeneratorStatus(unittest.IsolatedAsyncioTestCase):
    async def test_completed_run_timestamp_is_json_without_task_objects(self):
        request = Mock(
            app={
                "script_status": {
                    "alpha": {
                        "last_run": datetime(2026, 1, 1, tzinfo=timezone.utc),
                        "task": object(),
                        "status": "Completed",
                    }
                }
            }
        )
        response = await data_generator_orchestrator.status_handler(request)
        status = json.loads(response.text)["alpha"]
        self.assertEqual(status["last_run"], "2026-01-01T00:00:00+00:00")
        self.assertEqual(status["status"], "Completed")
        self.assertNotIn("task", status)


class LoopsSurviveRestarts(unittest.IsolatedAsyncioTestCase):
    """A pod restart (node reboot, rollout) resumes the loops an operator left running."""

    async def asyncSetUp(self):
        self.ran = []

        async def runner(name, status_map, conn):
            self.ran.append(name)

        self.real_runner = data_generator_orchestrator.script_runner
        data_generator_orchestrator.script_runner = runner
        self.db = sqlite3.connect(":memory:")
        data_generator_orchestrator.ensure_db_schema(self.db)

    async def asyncTearDown(self):
        data_generator_orchestrator.script_runner = self.real_runner
        self.db.close()

    def scripts(self):
        return {name: {"running": False, "task": None, "status": "Stopped"} for name in ("alpha", "beta")}

    async def toggle(self, status_map, name, action):
        request = Mock(query={"script": name, "action": action}, app={"script_status": status_map, "db_conn": self.db})
        await data_generator_orchestrator.toggle_handler(request)

    async def test_a_started_loop_resumes_after_a_restart_and_a_stopped_one_does_not(self):
        before = self.scripts()
        await self.toggle(before, "alpha", "start")
        await self.toggle(before, "beta", "start")
        await self.toggle(before, "beta", "stop")

        after = self.scripts()
        self.assertEqual(data_generator_orchestrator.resume_loops(after, self.db), ["alpha"])
        await asyncio.sleep(0)
        self.assertTrue(after["alpha"]["running"])
        self.assertFalse(after["beta"]["running"])
        self.assertEqual(self.ran.count("alpha"), 2)
