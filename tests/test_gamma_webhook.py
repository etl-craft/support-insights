import json
import os
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "generators"))
import gamma_webhook
from aiohttp import web


class GammaDelivery(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.database = str(Path(directory.name) / "state.db")
        environment = patch.dict(os.environ, SQLITE_DB_FILE=self.database)
        environment.start()
        self.addCleanup(environment.stop)
        self.connection = Mock()
        self.connect = patch.object(
            gamma_webhook.trino.dbapi, "connect", return_value=self.connection
        )
        self.connect.start()
        self.addCleanup(self.connect.stop)
        self.record = {
            "eventName": "s3:ObjectCreated:Put",
            "eventTime": "2026-01-01T00:00:00Z",
            "s3": {
                "bucket": {"name": "gamma"},
                "object": {"key": "batch%27s%2Bfile.csv.gz", "eTag": "one", "size": 42},
            },
        }

    def test_receipt_replay_and_new_etag(self):
        gamma_webhook.deliver([self.record, self.record])
        execute = self.connection.cursor.return_value.execute
        self.assertEqual(execute.call_count, 1)
        sql, values = execute.call_args.args
        self.assertEqual(json.loads(values[0]), ["batch's+file.csv.gz", "one"])
        self.assertEqual(values[1], "batch's+file.csv.gz")
        self.assertNotIn("batch's", sql)
        self.record["s3"]["object"]["eTag"] = "two"
        gamma_webhook.deliver([self.record])
        self.assertEqual(execute.call_count, 2)
        self.assertEqual(json.loads(execute.call_args.args[1][0]), ["batch's+file.csv.gz", "two"])

    def test_crash_after_insert_may_repeat_the_same_version_key(self):
        gamma_webhook.deliver([self.record])
        with sqlite3.connect(self.database) as connection:
            connection.execute("DELETE FROM event_receipts")
        gamma_webhook.deliver([self.record])
        calls = self.connection.cursor.return_value.execute.call_args_list
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0].args[1], calls[1].args[1])

    def test_duckdb_lands_each_signal_as_a_json_file_and_never_opens_the_warehouse(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        with patch.dict(os.environ, SI_WAREHOUSE="duckdb", GAMMA_EVENTS_DIR=folder.name):
            gamma_webhook.deliver([self.record, self.record])
        files = list(Path(folder.name).glob("*.json"))
        self.assertEqual(len(files), 1)
        row = json.loads(files[0].read_text())
        self.assertEqual(json.loads(row["event_key"]), ["batch's+file.csv.gz", "one"])
        self.assertEqual((row["object_key"], row["etag"], row["size"]), ("batch's+file.csv.gz", "one", 42))
        self.assertEqual(row["event_time"], "2026-01-01 00:00:00+00:00")
        self.assertEqual(list(Path(folder.name).glob("*.tmp")), [])
        gamma_webhook.trino.dbapi.connect.assert_not_called()

    def deliver_by_api(self, warehouse, address, reply, status=200):
        answer = Mock(status=status, read=Mock(return_value=json.dumps(reply).encode()))
        answer.__enter__ = Mock(return_value=answer)
        answer.__exit__ = Mock(return_value=False)
        with (
            patch.dict(os.environ, SI_WAREHOUSE=warehouse, SI_WAREHOUSE_URL=address),
            patch.object(gamma_webhook, "urlopen", return_value=answer) as urlopen,
        ):
            gamma_webhook.deliver([self.record])
        request = urlopen.call_args.args[0]
        self.assertEqual(request.get_header("Authorization"), "Bearer se/cret")
        self.assertNotIn("batch", json.loads(request.data)["statement"])
        return request.full_url, json.loads(request.data)

    def test_snowflake_takes_each_signal_through_its_sql_api(self):
        url, body = self.deliver_by_api(
            "snowflake_iceberg",
            "snowflake://DEMO:se%2Fcret@ORG-MY_ACCOUNT/support_insights?warehouse=si_wh&role=SI",
            {"code": "090001"},
        )
        self.assertEqual(url, "https://org-my-account.snowflakecomputing.com/api/v2/statements")
        self.assertEqual((body["warehouse"], body["role"]), ("SI_WH", "SI"))
        self.assertEqual(
            [body["bindings"][str(n)]["value"] for n in range(2, 6)],
            ["batch's+file.csv.gz", "one", "42", "2026-01-01 00:00:00+00:00"],
        )

    def test_databricks_takes_each_signal_through_its_sql_api(self):
        url, body = self.deliver_by_api(
            "databricks_iceberg",
            "databricks://token:se%2Fcret@example.test/support_insights?http_path=/sql/1.0/warehouses/abc",
            {"status": {"state": "SUCCEEDED"}},
        )
        self.assertEqual(url, "https://example.test/api/2.0/sql/statements")
        self.assertEqual(body["warehouse_id"], "abc")
        self.assertEqual(
            {item["name"]: item["value"] for item in body["parameters"][1:]},
            {"object_key": "batch's+file.csv.gz", "etag": "one", "size": "42", "event_time": "2026-01-01 00:00:00+00:00"},
        )

    def test_a_signal_the_cloud_did_not_commit_is_not_receipted(self):
        for warehouse, address, reply, status in (
            ("snowflake_iceberg", "snowflake://d:se%2Fcret@a/support_insights?warehouse=w&role=r", {}, 202),
            ("databricks_iceberg", "databricks://token:se%2Fcret@h/support_insights?http_path=/sql/1.0/warehouses/a",
             {"status": {"state": "FAILED", "error": {"message": "table not found"}}}, 200),
        ):
            with self.subTest(warehouse=warehouse), self.assertRaisesRegex(RuntimeError, "expected the signal's row"):
                self.deliver_by_api(warehouse, address, reply, status)
        with sqlite3.connect(self.database) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM event_receipts").fetchone(), (0,))

    def test_wrong_bucket_is_refused(self):
        self.record["s3"]["bucket"]["name"] = "lake"
        with self.assertRaises(web.HTTPBadRequest) as caught:
            gamma_webhook.deliver([self.record])
        for part in ("lake", "object_key", "expected gamma bucket", "fix notification filter"):
            self.assertIn(part, caught.exception.text)
        self.connection.cursor.return_value.execute.assert_not_called()

    def test_bad_object_metadata_is_refused_before_inserting(self):
        import copy

        for field, value in [
            ("eTag", None),
            ("eTag", ""),
            ("size", -1),
            ("size", "42"),
            ("size", True),
        ]:
            record = copy.deepcopy(self.record)
            record["s3"]["object"][field] = value
            with (
                self.subTest(field=field, value=value),
                self.assertRaises(web.HTTPBadRequest) as caught,
            ):
                gamma_webhook.deliver([record])
            for part in (
                "batch's+file.csv.gz",
                repr(value),
                "expected",
                "fix notification payload",
            ):
                self.assertIn(part, caught.exception.text)
        self.connection.cursor.return_value.execute.assert_not_called()


class WebhookAuthentication(unittest.IsolatedAsyncioTestCase):
    async def test_bad_bearer_cannot_deliver(self):
        request = Mock(headers={"Authorization": "Bearer wrong"})
        with (
            patch.dict(os.environ, GAMMA_WEBHOOK_TOKEN="expected"),
            patch.object(gamma_webhook, "deliver") as deliver,
        ):
            with self.assertRaises(web.HTTPUnauthorized):
                await gamma_webhook.receive(request)
            deliver.assert_not_called()
