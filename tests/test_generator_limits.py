"""Run with python -m unittest discover -s tests."""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "generators"))
from db_operations import FIRST_GENERATED_ID, check_batch, next_id, revised_id


class GeneratorLimits(unittest.TestCase):
    def test_batches_are_bounded_but_not_rationed(self):
        for _ in range(20):
            self.assertEqual(check_batch("alpha", 1000), 1000)
        for count in [0, -1, 1001]:
            with self.assertRaisesRegex(RuntimeError, "expected 1..1000"):
                check_batch("alpha", count)


class SourceSequenceTest(unittest.TestCase):
    def test_ids_grow_without_reuse_and_revisions_stay_issued(self):
        last, issued = 10_000, []
        for _ in range(25_000):
            last = next_id(last)
            issued.append(last)
        self.assertEqual(len(set(issued)), len(issued))
        self.assertEqual(issued[0], FIRST_GENERATED_ID)
        self.assertFalse([i for i in issued if 90_000 <= i <= 90_099 or i <= 10_000])
        for _ in range(2_000):
            revised = revised_id(issued[-1])
            self.assertGreaterEqual(revised, issued[-1] - 5_000)
            self.assertLessEqual(revised, issued[-1])
