"""Deterministic generator outputs exercise the independent oracle's source formats."""

import json
import unittest
from pathlib import Path

from pipeline_oracle import eligible, expected


class SourceMeanings(unittest.TestCase):
    def test_three_generator_formats_have_the_expected_business_meanings(self):
        records = json.loads(
            (Path(__file__).parent / "fixtures/generator-records.json").read_text()
        )
        for client, rows in records.items():
            result = expected(client, rows[0])
            # The business key names its client: CLIENT_ALPHA-9000, CLIENT_BETA-9000, ...
            self.assertEqual(result["source_system_identifier"], f"CLIENT_{client.upper()}-9000")
            identity = {"alpha": 1, "beta": 11, "gamma": 21}[client]
            self.assertEqual(result["agent_id"], identity)
            self.assertEqual(result["support_area_id"], identity)
            self.assertEqual(result["customer_type_id"], identity)
            self.assertGreaterEqual(result["handle_time"], 0)
            self.assertGreaterEqual(result["work_time"], 0)
            self.assertIn(result["customer_rating"], range(1, 6))

    def test_incomplete_lookup_remains_an_ods_candidate(self):
        records = json.loads(
            (Path(__file__).parent / "fixtures/generator-records.json").read_text()
        )
        for client, field in (
            ("alpha", "AGENT_PSEUDO_NAME"),
            ("beta", "AGENT_CODE"),
            ("gamma", "AGENT_NAME"),
        ):
            data = dict(records[client][0])
            data[field] = None
            result = expected(client, data)
            self.assertIsNone(result["agent_id"])
            self.assertEqual(result["source_system_identifier"], f"CLIENT_{client.upper()}-9000")
            self.assertGreaterEqual(result["handle_time"], 0)

    def test_parseable_reject_is_excluded_and_incomplete_is_included(self):
        records = json.loads(
            (Path(__file__).parent / "fixtures/generator-records.json").read_text()
        )
        for client, inputs in records.items():
            rejected = expected(client, inputs[1])
            self.assertLess(rejected["handle_time"], 0)
            self.assertFalse(eligible(rejected))
            incomplete = expected(client, inputs[2])
            self.assertIsNone(incomplete["agent_id"])
            self.assertTrue(eligible(incomplete))
