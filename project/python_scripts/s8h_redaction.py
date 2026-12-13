"""Exercise the connector secret resolver with a synthetic noncredential value."""

import os

from etl_craft.config.resolve import resolve_named_secret
from etl_craft.scripting import ScriptResult, ScriptTask


def run(task: ScriptTask) -> ScriptResult:
    name = "SI_S8H_REDACTION_CANARY"
    os.environ[name] = f"synthetic-s8h-redaction:{task.pipeline_run_id}"
    value = resolve_named_secret(task.config, name)
    task.logger.info("S8.H connector canary: %s", value)
    return ScriptResult()
