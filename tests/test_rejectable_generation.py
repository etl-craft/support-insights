"""Compare actual Mongo operations, Kafka XML and compressed CSV with a hand-written oracle."""

import csv
import importlib
import io
import json
import os
import sys
from contextlib import ExitStack
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import Mock, patch
from xml.etree import ElementTree

import pytest

ROOT = Path(__file__).parents[1]
sys.path.insert(0, str(ROOT / "generators"))
import scenarios
from db_operations import FIRST_GENERATED_ID

TRUTH = json.loads((ROOT / "tests/fixtures/scenarios.json").read_text())


def spread(more):
    """A case's optional third field: an int repeats one key; {"keys": n} uses n consecutive keys."""
    if not more:
        return 1, 1
    return (1, more[0]["keys"]) if isinstance(more[0], dict) else (more[0], 1)


def expected(client, case, step):
    spec = TRUTH["clients"][client]
    key, _, *more = TRUTH["cases"][case][step]
    copies, keys = spread(more)
    changes = spec["changes"][case]
    if isinstance(changes, list):
        changes = changes[step]
    rows = []
    for each in range(key, key + keys):
        row = spec["base"] | changes | {spec["key"]: each if client == "alpha" else str(each)}
        if omitted := spec.get("omitted", {}).get(case):
            del row[omitted]
        rows += [row] * copies
    for companion, _ in TRUTH["companions"].get(case, []):
        rows.append(
            spec["base"]
            | (changes if case == "steward_refresh" else {})
            | {spec["key"]: companion if client == "alpha" else str(companion)}
        )
    return rows


@pytest.mark.parametrize("client", TRUTH["clients"])
def test_fixture_case_membership(client):
    assert (
        set(scenarios.catalog(client))
        == set(TRUTH["clients"][client]["changes"])
        == set(TRUTH["cases"])
    )


@pytest.mark.parametrize("client", TRUTH["clients"])
def test_generator_writes_fixture(client, tmp_path):
    with ExitStack() as stack:

        def replace(obj, name, **kwargs):
            return stack.enter_context(patch.object(obj, name, **kwargs))

        stack.enter_context(
            patch.dict(os.environ, SCRIPT_LOG_FILE=str(tmp_path / "generator.log"))
        )
        module = importlib.import_module(f"client_{client}_data_generator")
        replace(module, "connect_to_database")
        replace(module, "get_last_execution_info", return_value=None)
        replace(module, "fetch_lookup_list", return_value=["unused"])
        replace(module, "checkpoint_management")
        replace(module.random, "random", side_effect=AssertionError("random scenario"))
        replace(module.random, "randint", side_effect=AssertionError("random scenario"))
        wire = []
        if client == "alpha":
            replace(
                module,
                "_require_env",
                return_value=("host", 1, "db", "user", "", "table", 100),
            )
            mongo = replace(module, "connect_to_mongodb").return_value

            def bulk(operations, ordered):
                for operation in operations:
                    doc = operation._doc["$set"].copy()
                    # MongoDB expires a document two days after this stamp.
                    age = datetime.now(UTC) - doc.pop("created_at")
                    assert timedelta(0) <= age < timedelta(minutes=5)
                    assert doc.pop("record_id") == doc["INTERACTION_ID"]
                    assert (
                        doc.pop("_id")
                        == f"{doc.pop('serial_number')}-{doc['INTERACTION_ID']}"
                    )
                    wire.append(doc)

            mongo.bulk_write.side_effect = bulk
        elif client == "beta":
            replace(module, "_require_env", return_value=("host", "topic", 100))
            kafka = replace(module, "Producer").return_value
            kafka.produce.side_effect = lambda topic, payload, callback: wire.append(
                {node.tag: node.text for node in ElementTree.fromstring(payload)}
            )
        else:
            stack.enter_context(
                patch.dict(
                    os.environ,
                    GAMMA_SOURCE_USER="fixture-gamma-user",
                    GAMMA_SOURCE_PASSWORD="fixture-gamma-password",
                )
            )
            replace(module, "_require_env", return_value=("bucket", 100))
            replace(module, "_s3_client")
            replace(module, "_s3_list_gamma_files", return_value=0)

            def put(client, bucket, key, payload):
                scripts = str(ROOT / "project/python_scripts")
                with patch.object(sys, "path", [scripts, *sys.path]):
                    loader = importlib.import_module("minio_to_lnd")
                task = Mock(
                    event_keys=[json.dumps([key, "etag"])],
                    event_rows=[
                        {
                            "object_key": key,
                            "etag": "etag",
                            "size": len(payload),
                            "event_time": "2026-01-02T12:00:00+00:00",
                        }
                    ],
                )

                def receive(rows):
                    batch = list(rows)
                    wire.extend(
                        {
                            k.upper(): v
                            for k, v in row.items()
                            if k.upper() in module._HEADERS
                        }
                        for row in batch
                    )
                    return len(batch)

                task.replace_landing.side_effect = receive
                with patch.object(loader.boto3, "client") as s3:
                    s3.return_value.get_object.return_value = {
                        "ContentLength": len(payload),
                        "Body": io.BytesIO(payload),
                    }
                    loader.run(task)
                    assert s3.call_args.kwargs["aws_access_key_id"] == "fixture-gamma-user"
                    assert s3.call_args.kwargs["aws_secret_access_key"] == "fixture-gamma-password"

            replace(module, "_s3_put_object", side_effect=put)

        cases = TRUTH["cases"]
        selections = [[name] for name in cases] + [
            ["valid", "report_transferred"],
            ["all"],
        ]
        later = [name for name, batches in cases.items() if len(batches) == 2]
        selections += [[name + ":2"] for name in [*later, "all"]]
        for names in selections:
            args = [arg for name in names for arg in ("--scenario", name)]
            with patch.object(sys, "argv", ["generate", *args]):
                module.main()
            wanted = []
            for selection in names:
                name, _, second = selection.partition(":")
                selected = (later if second else cases) if name == "all" else [name]
                for case in selected:
                    if name == "all" and case in scenarios.ISOLATED:
                        continue
                    wanted.extend(expected(client, case, int(bool(second))))
            assert wire == wanted, (client, names)
            wire.clear()


def test_flags_counts_and_ods():
    with (ROOT / "project/config/business_rules.csv").open() as stream:
        rules = {
            r["BUSINESS_RULE_NAME"]: r["BUSINESS_RULE_TYPE"]
            for r in csv.DictReader(stream)
        }
    for client, spec in TRUTH["clients"].items():
        for case, batches in TRUTH["cases"].items():
            for key, name, *_ in batches:
                assert 10_000 < abs(key) < FIRST_GENERATED_ID
                outcome = TRUTH["outcomes"][
                    spec.get("outcome_overrides", {}).get(case, name)
                ]
                flags = outcome["flags"]
                assert all(
                    rules[f"{client} {flag}"] == kind for flag, kind in flags.items()
                )
                excluded = "REJECT" in flags.values()
                assert outcome["excluded_keys"] == int(excluded)
                assert outcome["ods"] == (not excluded and not outcome["load_reject"])
                assert outcome["ods_keys"] == int(outcome["ods"])


@pytest.mark.parametrize("client", TRUTH["clients"])
def test_source_fields_reach_the_named_rules(client):
    """Execute the demo projection and rule predicates against independent source rows."""
    import duckdb

    spec = TRUTH["clients"][client]
    table = f"cdc.client_{client}_cs_data"
    wanted = {}
    with duckdb.connect() as db:
        db.execute("CREATE SCHEMA cdc")
        db.execute("CREATE SCHEMA ds")
        for seed in ("sources", "agents", "support_areas", "customer_types"):
            path = ROOT / f"project/seeds/support_insights/ds/{seed}/data.csv"
            db.execute(
                f"CREATE TABLE ds.{seed} AS SELECT * FROM read_csv(?, delim='|')",
                [str(path)],
            )
        columns = [spec["key"], *spec["base"]]
        schema = ", ".join(f"{column} VARCHAR" for column in columns)
        db.execute(
            f"CREATE TABLE {table} (row_id BIGINT, pipeline_run_id BIGINT, task_run_id BIGINT, source_system_identifier VARCHAR, {schema})"
        )
        inserts = []
        for case, batches in TRUTH["cases"].items():
            for step, (native_id, outcome, *_) in enumerate(batches):
                if TRUTH["outcomes"][outcome]["load_reject"]:
                    continue  # Exercised against the managed loader in test_load_rejects.
                row = expected(client, case, step)[0]
                outcome = spec.get("outcome_overrides", {}).get(case, outcome)
                row_id = len(inserts) + 1
                inserts.append(
                    [
                        row_id,
                        1,
                        2,
                        f"CLIENT_{client.upper()}-{native_id}",
                        *(row.get(name) for name in columns),
                    ]
                )
                wanted[row_id] = TRUTH["outcomes"][outcome]["flags"]
        malformed = {
            "alpha": (
                "CONTACT_DATE",
                "RESOLVED_IN_FIRST_CONTACT",
                "INTERACTION_DURATION",
                "TOTAL_TIME",
                "RATING",
            ),
            "beta": (
                "DATE_OF_INTERACTION",
                "FIRST_CONTACT_SOLVE",
                "CONTACT_DURATION",
                "AFTER_CONTACT_WORK_TIME",
                "SUPPORT_RATING",
            ),
            "gamma": (
                "DATE_OF_CALL",
                "RESOLVED_IN_FIRST_CONTACT",
                "DURATION",
                "WORK_TIME",
                "RATING",
            ),
        }
        for field, reject in zip(
            malformed[client],
            (None, None, "negative_duration", "negative_duration", "invalid_rating"),
            strict=True,
        ):
            if reject == "negative_duration" or (
                client == "beta" and reject == "invalid_rating"
            ):
                continue  # These values now go through the managed type check.
            row = expected(client, "valid", 0)[0] | {field: "invalid"}
            row_id = len(inserts) + 1
            inserts.append(
                [
                    row_id,
                    1,
                    2,
                    f"CLIENT_{client.upper()}-90000",
                    *(row.get(name) for name in columns),
                ]
            )
            wanted[row_id] = {"missing_fields": "INCOMPLETE"}
            if reject:
                wanted[row_id][reject] = "REJECT"
        db.executemany(
            f"INSERT INTO {table} VALUES ({','.join('?' for _ in inserts[0])})", inserts
        )
        sql = (ROOT / f"project/sql_scripts/{client}_cdc_to_preods.duckdb.sql").read_text()
        db.execute(
            f"CREATE VIEW stage AS SELECT source_record_id + 1000 AS row_id, * REPLACE (CAST(handle_time AS BIGINT) AS handle_time, "
            f"CAST(work_time AS BIGINT) AS work_time, CAST(customer_rating AS BIGINT) AS customer_rating) FROM ({sql})"
        )
        actual = {row_id: {} for row_id in wanted}
        with (ROOT / "project/config/business_rules.csv").open() as stream:
            for rule in csv.DictReader(stream):
                if rule["TASK_CODE"] != client + "_rules":
                    continue
                if rule["BUSINESS_RULE_LEVEL"] != "ROW":
                    continue  # Table checks: test_table_rules_judge_the_batch_and_the_table.
                predicate = rule["BUSINESS_RULE_SQL"].replace(
                    "$$rows_in_scope", "stage"
                )
                for (stage_id,) in db.execute(predicate).fetchall():
                    name = rule["BUSINESS_RULE_NAME"].removeprefix(client + " ")
                    actual[stage_id - 1000][name] = rule["BUSINESS_RULE_TYPE"]
        assert actual == wanted


def table_rules():
    with (ROOT / "project/config/business_rules.csv").open() as stream:
        return {
            r["BUSINESS_RULE_NAME"]: r
            for r in csv.DictReader(stream)
            if r["BUSINESS_RULE_LEVEL"] == "TABLE"
        }


def judge(db, rule):
    import sqlglot

    sql = rule["BUSINESS_RULE_SQL"].replace("$$rows_in_scope", "stage")
    sql = sqlglot.transpile(sql, read="trino", write="duckdb")[0]
    [row] = db.execute(sql).fetchall()
    return row[:2]


def test_table_rules_judge_the_batch_and_the_table():
    """The spike batch fails Beta's REJECT check; every other delivery passes it."""
    import duckdb

    rules = table_rules()
    assert {(n, r["BUSINESS_RULE_TYPE"]) for n, r in rules.items()} == {
        ("beta negative_spike", "REJECT"),
        ("beta transferred_share", "REPORT"),
    }
    expected_rule = TRUTH["table_rules"]["reject_table_spike"]
    spike = rules[f"beta {expected_rule['rule']}"]
    negative = {"negative", "multi"}

    def batch(cases):
        # Staging keeps one row per key, so the rule sees distinct keys, not delivered copies.
        rows = {}
        for case in cases:
            for native_id, outcome, *more in TRUTH["cases"][case][:1]:
                bad = -1 if outcome in negative else 60
                for key in range(native_id, native_id + spread(more)[1]):
                    rows[key] = ("BETA", bad, 60)
        return list(rows.values())

    with duckdb.connect() as db:
        db.execute("CREATE TABLE stage (load_source VARCHAR, handle_time BIGINT, work_time BIGINT)")
        mixed = [c for c in TRUTH["cases"] if c not in scenarios.ISOLATED]
        for cases, wanted in (
            (["reject_table_spike"], (expected_rule["passed"], expected_rule["observed"])),
            (mixed, ("Y", None)),
            (["reject_negative_duration"], ("Y", "1 of 1")),
        ):
            db.execute("DELETE FROM stage")
            db.executemany("INSERT INTO stage VALUES (?, ?, ?)", batch(cases))
            # Another client's rows in the same stage never count toward Beta's batch.
            db.execute("INSERT INTO stage VALUES ('ALPHA', -1, -1)")
            passed, observed = judge(db, spike)
            assert passed == wanted[0], cases
            assert wanted[1] is None or observed == wanted[1]

        share = rules["beta transferred_share"]
        db.execute("CREATE SCHEMA ods")
        db.execute(
            "CREATE TABLE ods.interactions (source_system_identifier VARCHAR, interaction_status VARCHAR)"
        )
        for transferred, wanted in ((1, ("Y", "1 of 4")), (2, ("N", "2 of 4"))):
            db.execute("DELETE FROM ods.interactions")
            db.executemany(
                "INSERT INTO ods.interactions VALUES (?, ?)",
                [(f"CLIENT_BETA-{i}", "TRANSFERRED" if i < transferred else "COMPLETED") for i in range(4)]
                + [("CLIENT_ALPHA-1", "TRANSFERRED")],
            )
            assert judge(db, share) == wanted
