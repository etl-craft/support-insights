"""Run the demo from the CDC boundary through its managed tasks on SQLite and DuckDB."""

import ast
import csv
import os
import secrets
import shutil
import sqlite3
import subprocess
import sys
from pathlib import Path

import duckdb
import pytest

from test_rejectable_generation import ROOT, TRUTH, expected


ODS_TABLES = ("interactions", "agents", "support_areas", "customer_types")
STAGE = "pre_ods.customer_support_stage"
REJECTS = STAGE + "__rejects"
ODS = "ods.interactions"


def write_local_config(path, *, stewardship=False):
    """Keep the project's CDC-to-ODS tasks, with local scheduling and DuckDB syntax."""
    tasks = {"setup_pre_ods_customer_support_stage"}
    for target in ODS_TABLES:
        tasks.add(f"setup_ods_{target}")
    for client in TRUTH["clients"]:
        tasks.add(f"setup_cdc_client_{client}_cs_data")
        tasks.update(f"{client}_{name}" for name in ("preods_delete", "cdc_to_preods", "rules"))
        tasks.update(f"{client}_preods_to_ods_{target}" for target in ODS_TABLES)
    pipelines = {"SI_SETUP", *("SI_CLIENT_" + c.upper() for c in TRUTH["clients"])}
    if stewardship:
        with (ROOT / "project/config/tasks.csv").open() as stream:
            for row in csv.DictReader(stream):
                pipeline, task = row["PIPELINE_CODE"], row["TASK_CODE"]
                if pipeline.startswith("SI_STEWARD_") or pipeline == "SI_REFERENCE":
                    pipelines.add(pipeline)
                    if row["HANDLER"] != "ALERT":
                        tasks.add(task)
                if pipeline == "SI_SETUP" and task.startswith(
                    (
                        "setup_lnd_steward_",
                        "setup_prs_steward_",
                        "setup_cdc_steward_",
                        "setup_dwh_",
                    )
                ):
                    tasks.add(task)
    for source in (ROOT / "project/config").glob("*.csv"):
        with (
            source.open(newline="") as inp,
            (path / "config" / source.name).open("w", newline="") as out,
        ):
            reader = csv.DictReader(inp)
            writer = csv.DictWriter(out, reader.fieldnames)
            writer.writeheader()
            for row in reader:
                if row.get("DATA_TYPE") == "TIMESTAMP(6) WITH TIME ZONE":
                    row["DATA_TYPE"] = "TIMESTAMPTZ"  # DuckDB spelling for microsecond precision.
                if "TASK_CODE" in row and row["TASK_CODE"] not in tasks:
                    continue
                if source.stem == "pipelines":
                    if row["PIPELINE_CODE"] not in pipelines:
                        continue
                    row.update(
                        MAX_PARALLEL_TASKS="1",
                        RUN_SCHEDULE="",
                        AUTO_RESTART_CONDITION="",
                    )
                if (
                    row.get("PIPELINE_CODE", "").startswith("SI_CLIENT_")
                    and row.get("TASK_CODE", "").endswith("_preods_delete")
                    and "RUN_CONDITION" in row
                ):
                    row["RUN_CONDITION"] = ""  # The fixture supplies the client CDC delivery.
                if row.get("PARAMETER_NAME") in {
                    "POOL",
                    "MEMORY_REQUEST_MB",
                    "CPU_REQUEST",
                }:
                    continue
                if row.get("PARAMETER_NAME") == "SCRIPT_FILE":
                    script = Path(row["PARAMETER_VALUE"])
                    source = ROOT / "project" / script
                    destination = (path / script).parent
                    destination.mkdir(exist_ok=True)
                    candidates = [source, *source.parent.glob(f"{source.stem}.*.sql")]
                    for candidate in candidates:
                        if candidate.is_file():
                            shutil.copyfile(candidate, destination / candidate.name)
                writer.writerow(row)


@pytest.fixture(scope="module")
def project(tmp_path_factory):
    return local_project(tmp_path_factory.mktemp("load-rejects"))


def local_project(path, *, stewardship=False):
    for folder in ("config", "sql_scripts", "python_scripts", "logs", "migrations"):
        (path / folder).mkdir()
    write_local_config(path, stewardship=stewardship)
    connector = (
        (ROOT / "ci/craft-connector.yml").read_text().replace("__BUNDLES__", str(path / "bundles"))
    )
    (path / "craft-connector.yml").write_text(connector)
    (path / "bootstrap.yml").write_text(
        connector[: connector.index("Orchestration:")] + connector[connector.index("Deployment:") :]
    )
    env = dict(
        os.environ,
        PRIVACY_HMAC="offline-test",
        XDG_CONFIG_HOME=str(path / "xdg"),
        OPENBLAS_NUM_THREADS="1",
        OMP_NUM_THREADS="1",
    )

    def cli(*args, bootstrap=False, password=None, ok=True):
        command = [
            str(Path(sys.executable).with_name("etl-craft")),
            "--config",
            "bootstrap.yml" if bootstrap else "craft-connector.yml",
            *args,
        ]
        result = subprocess.run(
            command,
            cwd=path,
            env=env,
            input=password,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            timeout=180,
        )
        assert (result.returncode == 0) == ok, result.stdout
        return result.stdout

    password = secrets.token_urlsafe(24) + "\n"
    cli("init-db", bootstrap=True)
    cli(
        "setup",
        "--admin-name",
        "tester",
        "--password-stdin",
        bootstrap=True,
        password=password,
    )
    cli(
        "login",
        "--name",
        "tester",
        "--password-stdin",
        bootstrap=True,
        password=password,
    )
    cli(
        "project",
        "add",
        "--project",
        "support_insights",
        "--name",
        "Support Insights",
        "--environment-type",
        "CUSTOM",
        "--reason",
        "offline test",
        bootstrap=True,
    )
    with duckdb.connect(str(path / "warehouse.duckdb")) as db:
        db.execute((ROOT / "ci/warehouse.sql").read_text())
        if stewardship:
            shutil.copytree(ROOT / "project/seeds", path / "seeds")
            shutil.copytree(
                ROOT / "project/validation_scripts",
                path / "validation_scripts",
                dirs_exist_ok=True,
                ignore=shutil.ignore_patterns("__pycache__"),
            )
        for seed in () if stewardship else ("sources", "agents", "support_areas", "customer_types"):
            file = ROOT / f"project/seeds/warehouse/ds/{seed}/data.csv"
            db.execute(
                f"CREATE TABLE ds.{seed} AS SELECT * FROM read_csv(?, delim='|')",
                [str(file)],
            )
        if not stewardship:
            for column in ("pipeline_run_id", "pipeline_id", "task_run_id", "row_id"):
                db.execute(f"ALTER TABLE ds.sources ADD COLUMN {column} BIGINT")
    cli("deploy")
    cli(
        "run",
        "--pipeline-code",
        "SI_SETUP",
        "--run-key",
        "setup",
        "--reason",
        "offline setup",
    )
    return path, cli


class Client:
    def __init__(self, project, client):
        self.path, self.cli = project
        self.client = client
        self.spec = TRUTH["clients"][client]
        self.prefix = f"CLIENT_{client.upper()}-"
        self.pipeline = "SI_CLIENT_" + client.upper()

    def warehouse(self, sql, params=()):
        with duckdb.connect(str(self.path / "warehouse.duckdb")) as db:
            return db.execute(sql, params).fetchall()

    def audit(self, sql, params=()):
        with sqlite3.connect(self.path / "ci-engine.db") as db:
            return db.execute(sql, params).fetchall()

    def deliver(self, rows):
        table = f"cdc.client_{self.client}_cs_data"
        fields = [self.spec["key"], *self.spec["base"]]
        with duckdb.connect(str(self.path / "warehouse.duckdb")) as db:
            db.execute(f"DELETE FROM {table}")
            for idx, row in enumerate(rows, 1):
                values = [
                    idx,
                    1,
                    1,
                    self.prefix + str(row[self.spec["key"]]),
                    *(row.get(f) for f in fields),
                ]
                names = ", ".join(
                    [
                        "row_id",
                        "pipeline_run_id",
                        "task_run_id",
                        "source_system_identifier",
                        *fields,
                    ]
                )
                db.execute(
                    f"INSERT INTO {table} ({names}) VALUES ({','.join('?' for _ in values)})",
                    values,
                )

    def run(self, key, **options):
        self.cli(
            "run",
            "--pipeline-code",
            self.pipeline,
            "--run-key",
            self.client + "-" + key,
            "--reason",
            "offline delivery",
            **options,
        )
        return self.audit(
            "SELECT pipeline_run_id FROM aud_pipelines_run_log WHERE run_key=?",
            (self.client + "-" + key,),
        )[0][0]

    def check_reject(self, run_id, case):
        native, outcome = TRUTH["cases"][case][0]
        reason = TRUTH["outcomes"][outcome]
        assert self.warehouse(
            f"SELECT source_system_identifier, reject_column, lower(reject_reason) FROM {REJECTS} "
            "WHERE pipeline_run_id=?",
            [run_id],
        ) == [(self.prefix + str(native), reason["reject_column"], reason["reject_reason"])]
        for table in (STAGE, ODS):
            assert (
                self.warehouse(
                    f"SELECT row_id FROM {table} WHERE source_system_identifier=?",
                    [self.prefix + str(native)],
                )
                == []
            )


@pytest.mark.parametrize("client", TRUTH["clients"])
def test_load_rejects_and_correction(project, client):
    demo = Client(project, client)
    spec, prefix = demo.spec, demo.prefix
    rows = expected(client, "load_reject", 0) + expected(client, "correction", 0)
    if client == "beta":
        rows += [
            spec["base"] | {spec["key"]: str(key), "CONTACT_DURATION": value}
            for key, value in [(90030, "60"), (90031, ""), (90032, "00060")]
        ]
    demo.deliver(rows)
    first = demo.run("mixed")
    demo.check_reject(first, "load_reject")
    if client == "beta":
        assert demo.warehouse(
            f"SELECT source_system_identifier, handle_time FROM {ODS} WHERE "
            "source_system_identifier IN (?,?,?,?) ORDER BY 1",
            [prefix + str(k) for k in (90028, 90030, 90031, 90032)],
        ) == [
            (prefix + str(k), v) for k, v in [(90028, 60), (90030, 60), (90031, None), (90032, 60)]
        ]
    check_correction(demo, first)


def check_correction(demo, first):
    client, spec, prefix = demo.client, demo.spec, demo.prefix
    follow = TRUTH["correction_followup"]
    corrected = prefix + str(TRUTH["cases"]["correction"][0][0])
    old_id = demo.warehouse(
        f"SELECT row_id FROM {STAGE} WHERE source_system_identifier=?", [corrected]
    )[0][0]
    flags = (
        "SELECT r.active_flag, r.end_date, r.business_rule_id FROM aud_business_rules_results r "
        "JOIN cfg_business_rules b USING (business_rule_id) WHERE r.business_rule_key=? AND b.business_rule_name=?"
    )
    key = (str(old_id), client + " " + follow["rule"])
    assert demo.audit(flags, key)[0][:2] == ("Y", None)
    # Every flag produced in this run belongs to an admitted stage row.
    flagged = demo.audit(
        "SELECT DISTINCT business_rule_key FROM aud_business_rules_results r "
        "JOIN aud_business_rules_run_log l USING (business_rule_run_id) "
        "JOIN aud_task_run_log t USING (task_run_id) WHERE t.pipeline_run_id=?",
        (first,),
    )
    assert {int(k) for (k,) in flagged} <= {
        k for (k,) in demo.warehouse(f"SELECT row_id FROM {STAGE} WHERE pipeline_run_id=?", [first])
    }
    work_field = {"alpha": "TOTAL_TIME", "beta": "AFTER_CONTACT_WORK_TIME", "gamma": "WORK_TIME"}[
        client
    ]
    rows = expected(client, "correction", 1) + [
        spec["base"] | {spec["key"]: "90033", work_field: "abc"}
    ]
    if client == "beta":
        rows.extend(
            [
                spec["base"] | {spec["key"]: "90034", "SUPPORT_RATING": "abc"},
                spec["base"] | {spec["key"]: "90035"},
            ]
        )
    demo.deliver(rows)
    second = demo.run("correction")
    expected_columns = [(prefix + "90033", "work_time")]
    if client == "beta":
        expected_columns.append((prefix + "90034", "customer_rating"))
    assert (
        demo.warehouse(
            f"SELECT source_system_identifier, reject_column FROM {REJECTS} "
            "WHERE pipeline_run_id=? ORDER BY 1",
            [second],
        )
        == expected_columns
    )
    active, ended, rule_id = demo.audit(flags, key)[0]
    assert active == follow["active_flag"] and ended
    task_log = demo.audit(
        "SELECT task_log FROM aud_task_run_log JOIN cfg_tasks USING(task_id) "
        "WHERE pipeline_run_id=? AND task_code=?",
        (second, client + "_rules"),
    )[0][0]
    values = dict(
        line.split(" = ", 1) for line in task_log.splitlines() if line.startswith("BUSINESS_RULE_")
    )
    assert ast.literal_eval(values[f"BUSINESS_RULE_{rule_id}"])["gone"] >= follow["gone_min"]
    assert demo.warehouse(
        f"SELECT handle_time FROM {ODS} WHERE source_system_identifier=?", [corrected]
    ) == [(60,)]


def test_load_reject_over_limit(project):
    client = "beta"
    demo = Client(project, client)
    # Start with a populated client slice even when this case runs by itself.
    demo.deliver(expected(client, "valid", 0))
    demo.run("before-failure")
    before = demo.warehouse(f"SELECT * FROM {STAGE} ORDER BY row_id")
    other = demo.warehouse(f"SELECT * FROM {STAGE} WHERE load_source <> 'BETA' ORDER BY row_id")
    assert before != other

    def ods_snapshot():
        return {
            table: demo.warehouse(f"SELECT * FROM ods.{table} ORDER BY row_id")
            for table in ODS_TABLES
        }

    ods_before = ods_snapshot()
    demo.deliver(expected(client, "load_reject_over_limit", 0))
    failed = demo.run("over-limit", ok=False)
    assert demo.audit(
        "SELECT status FROM aud_pipelines_run_log WHERE pipeline_run_id=?", (failed,)
    ) == [("FAILED",)]
    tasks = demo.audit(
        "SELECT task_code, status, error_message FROM aud_task_run_log JOIN cfg_tasks USING(task_id) "
        "WHERE pipeline_run_id=? ORDER BY task_run_id",
        (failed,),
    )
    assert [(code, status) for code, status, _ in tasks[:2]] == [
        ("beta_preods_delete", "SUCCESS"),
        ("beta_cdc_to_preods", "FAILED"),
    ]
    skipped = {code for code, status, _ in tasks[2:] if status == "SKIPPED"}
    assert skipped == {"beta_rules", *("beta_preods_to_ods_" + table for table in ods_before)}
    assert (
        demo.audit(
            "SELECT task_code FROM aud_task_attempts JOIN aud_task_run_log USING (task_run_id) "
            "JOIN cfg_tasks USING (task_id) WHERE pipeline_run_id=? AND task_code LIKE 'beta_preods_to_ods_%'",
            (failed,),
        )
        == []
    )
    assert "1 of 1 row(s) do not fit, more than REJECT_LIMIT=50% allows (0)" in tasks[1][2]
    demo.check_reject(failed, "load_reject_over_limit")
    assert demo.warehouse(f"SELECT * FROM {STAGE} ORDER BY row_id") == other
    assert ods_snapshot() == ods_before
    demo.deliver(expected(client, "load_reject_over_limit", 1))
    demo.cli(
        "run",
        "--pipeline-code",
        demo.pipeline,
        "--run-id",
        str(failed),
        "--task-code",
        "beta_cdc_to_preods",
        "--rerun",
        "--with-downstream",
        "--reason",
        "corrected CDC delivery",
    )
    assert demo.audit(
        "SELECT status FROM aud_pipelines_run_log WHERE pipeline_run_id=?", (failed,)
    ) == [("SUCCESS",)]
    for table in (STAGE, ODS):
        assert demo.warehouse(
            f"SELECT handle_time FROM {table} WHERE source_system_identifier=?",
            [demo.prefix + "90029"],
        ) == [(60,)]
