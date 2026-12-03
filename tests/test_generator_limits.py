"""Run with python -m unittest discover -s tests."""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "generators"))
from db_operations import check_batch


class GeneratorLimits(unittest.TestCase):
    def test_batches_are_bounded_but_not_rationed(self):
        for _ in range(20):
            self.assertEqual(check_batch("alpha", 1000), 1000)
        for count in [0, -1, 1001]:
            with self.assertRaisesRegex(RuntimeError, "expected 1..1000"):
                check_batch("alpha", count)
