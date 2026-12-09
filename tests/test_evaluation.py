"""Check that the evaluator rejects bad accounting and retry evidence."""

import unittest
from copy import deepcopy
from datetime import UTC, datetime, timedelta

from intake_pipeline.evaluation.checks import accounting, recovery_evidence, retry_problems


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


class RecoveryEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.at = datetime.now(UTC)
        self.kill = {"at": self.at, "item": {
            "tenant": "a", "item_id": "item", "owner_token": "victim", "worker_id": "w1",
        }}
        self.claims = [
            {**self.kill["item"], "finished_at": None},
            {"tenant": "a", "item_id": "item", "owner_token": "new", "worker_id": "w2",
             "claimed_at": self.at + timedelta(seconds=3),
             "processing_started_at": self.at + timedelta(seconds=4), "finished_at": None},
        ]
        self.items = [{"tenant": "a", "item_id": "item", "state": "succeeded"}]

    def test_abandoned_claim_is_recovered_and_item_finishes(self):
        self.assertEqual(recovery_evidence(self.kill, self.claims, self.items), (True, 4, True))

    def test_finished_victim_is_a_selection_kill_race(self):
        self.claims[0]["finished_at"] = self.at + timedelta(milliseconds=10)
        self.assertFalse(recovery_evidence(self.kill, self.claims, self.items)[0])

    def test_missing_victim_is_not_evidence_of_abandonment(self):
        self.assertFalse(recovery_evidence(self.kill, self.claims[1:], self.items)[0])

    def test_takeover_requires_same_item_and_tenant_and_different_worker(self):
        for field, value in (("item_id", "other"), ("tenant", "b"), ("worker_id", "w1"),
                             ("owner_token", "victim"), ("processing_started_at", None),
                             ("claimed_at", self.at - timedelta(seconds=1))):
            with self.subTest(field=field):
                claims = deepcopy(self.claims)
                claims[1][field] = value
                self.assertEqual(recovery_evidence(self.kill, claims, self.items), (True, None, False))

    def test_processing_is_not_terminal_completion(self):
        self.items[0]["state"] = "processing"
        self.assertEqual(recovery_evidence(self.kill, self.claims, self.items), (True, 4, False))
