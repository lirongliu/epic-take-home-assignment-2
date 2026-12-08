"""Check that the evaluator rejects bad accounting and retry evidence."""

import unittest
from datetime import UTC, datetime, timedelta

from intake_pipeline.evaluation.checks import accounting, retry_problems


class EvaluationTests(unittest.TestCase):
    def test_unknown_attempt_can_be_billed_or_unbilled(self):
        attempts = [{"http_status": 200}, {"http_status": None}]
        for billed in (1, 2):
            with self.subTest(billed=billed):
                stats = {
                    "billed_calls": billed,
                    "successful_calls": billed,
                    "server_error_calls": 0,
                    "over_capacity_calls": 0,
                    "disconnected_calls": 0,
                }
                result = accounting(attempts, stats)
                self.assertEqual(result["problems"], [])
                self.assertEqual(result["unknown_attempts"], 1)
                self.assertEqual(result["unbilled_reservations"], 2 - billed)

    def test_unexplained_billing_is_not_a_pass(self):
        stats = {
            "billed_calls": 2,
            "successful_calls": 2,
            "server_error_calls": 0,
            "over_capacity_calls": 0,
            "disconnected_calls": 0,
        }
        self.assertTrue(accounting([{"http_status": 200}], stats)["problems"])
        stats["billed_calls"] = 1
        self.assertTrue(accounting([{"http_status": 200}], stats)["problems"])

    def test_retry_timing_and_policy_are_checked(self):
        start = datetime.now(UTC)
        attempts = [
            {
                "item_id": "one",
                "attempt": 1,
                "http_status": 500,
                "started_at": start,
                "retry_delay": 0.25,
                "retry_at": start + timedelta(seconds=1),
            },
            {
                "item_id": "one",
                "attempt": 2,
                "http_status": 200,
                "started_at": start + timedelta(seconds=2),
                "retry_delay": None,
            },
        ]
        items = [{"item_id": "one", "attempts": 2}]
        self.assertEqual(retry_problems(items, attempts), [])
        attempts[1]["started_at"] = start
        self.assertIn(
            "next attempt started before its scheduled retry time", retry_problems(items, attempts)
        )
        attempts[0]["http_status"] = 400
        self.assertIn(
            "retry scheduled for a permanent HTTP outcome", retry_problems(items, attempts)
        )

    def test_attempt_budget_and_sequence_are_checked(self):
        problems = retry_problems([{"item_id": "one", "attempts": 6}], [])
        self.assertTrue(any("budget exceeded" in p for p in problems))
        self.assertTrue(any("sequence mismatch" in p for p in problems))
