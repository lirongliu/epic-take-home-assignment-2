"""HTTP-only conformance tests for a separately running annotation stub.

Set STUB_URL to override http://localhost:8080. Tests reset shared server state,
so use a dedicated instance and run sequentially. No implementation is imported.
"""

import asyncio
import base64
import hashlib
import json
import os
import time
import unittest

import aiohttp

STUB_URL = os.getenv("STUB_URL", "http://localhost:8080").rstrip("/")
DEFAULTS = {
    "latency_mode": "fixed",
    "latency_ms": 150,
    "latency_jitter_min_ms": 50,
    "latency_jitter_max_ms": 250,
    "latency_seed": 20260803,
    "failure_every_n": 7,
    "failure_status": 500,
    "in_flight_capacity": 2,
}
BODY = {"content_b64": base64.b64encode(b"example content").decode()}


class StubConformanceTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.client = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5))
        self.addAsyncCleanup(self.client.close)
        response = await self.request("GET", "/healthz")
        self.assertEqual(response.status, 200)
        await self.reset(**DEFAULTS)
        self.addAsyncCleanup(self.restore_defaults)

    async def restore_defaults(self):
        await self.wait_until(lambda s: s["current_in_flight"] == 0)
        await self.reset(**DEFAULTS)

    async def request(self, method, path, **kwargs):
        """Buffer the body before releasing the connection; JSON remains readable."""
        async with self.client.request(method, STUB_URL + path, **kwargs) as response:
            await response.read()
            return response

    async def annotate(self, body=None):
        return await self.request("POST", "/v1/annotate", json=BODY if body is None else body)

    async def stats(self):
        response = await self.request("GET", "/v1/stats")
        self.assertEqual(response.status, 200)
        return await response.json()

    async def reset(self, **patch):
        response = await self.request("POST", "/v1/reset", json=patch)
        self.assertEqual(response.status, 200, await response.text())
        return await response.json()

    async def wait_until(self, predicate, timeout=5):
        deadline = time.monotonic() + timeout
        current = None
        while time.monotonic() < deadline:
            current = await self.stats()
            if predicate(current):
                return current
            await asyncio.sleep(0.01)
        self.fail(f"Timed out waiting for stub state; last counters: {current}")

    async def test_annotations_are_stable_and_every_repeat_is_billed(self):
        await self.reset(failure_every_n=0, latency_ms=0)
        annotations = []
        for _ in range(3):
            response = await self.annotate()
            self.assertEqual(response.status, 200)
            annotations.append((await response.json())["annotation"])
        self.assertEqual(annotations[0], annotations[1])
        self.assertEqual(annotations[0], annotations[2])
        self.assertEqual(annotations[0]["sha256"], hashlib.sha256(b"example content").hexdigest())
        self.assertEqual((await self.stats())["billed_calls"], 3)
        self.assertEqual((await self.stats())["current_in_flight"], 0)
        # Skipping empty files is the pipeline's responsibility, not the stub's.
        self.assertEqual((await self.annotate({"content_b64": ""})).status, 200)
        self.assertEqual((await self.stats())["billed_calls"], 4)

    async def test_invalid_payload_is_not_billed(self):
        bodies = [
            None,
            [],
            {},
            {"content_b64": 123},
            {"content_b64": "%%%"},
            {"content_b64": "YQ"},
            {"content_b64": "é"},
            {"content_b64": "_w=="},
            {**BODY, "tenant": "a"},
            {**BODY, "idempotency_key": "x"},
        ]
        for body in bodies:
            with self.subTest(body=body):
                response = await self.request(
                    "POST",
                    "/v1/annotate",
                    data=json.dumps(body),
                    headers={"Content-Type": "application/json"},
                )
                self.assertEqual(response.status, 400)
                self.assertEqual((await response.json())["error"]["code"], "invalid_request")
                self.assertEqual((await self.stats())["billed_calls"], 0)

    async def test_invalid_json_and_content_type_are_not_billed(self):
        for content, content_type in [("{", "application/json"), (json.dumps(BODY), "text/plain")]:
            with self.subTest(content_type=content_type):
                response = await self.request(
                    "POST", "/v1/annotate", data=content, headers={"Content-Type": content_type}
                )
                self.assertEqual(response.status, 400)
        self.assertEqual((await self.stats())["billed_calls"], 0)

    async def test_default_failure_schedule_and_reset(self):
        await self.reset(latency_ms=0)
        for _ in range(2):
            responses = [await self.annotate() for _ in range(14)]
            self.assertEqual([r.status for r in responses], [200] * 6 + [500] + [200] * 6 + [500])
            for response in responses:
                self.assertNotIn("Retry-After", response.headers)
                if response.status == 500:
                    self.assertEqual((await response.json())["error"]["code"], "server_error")
            counters = await self.stats()
            self.assertEqual(counters["billed_calls"], 14)
            self.assertEqual(counters["server_error_calls"], 2)
            self.assertEqual(counters["over_capacity_calls"], 0)
            self.assertEqual((await self.request("POST", "/v1/reset")).status, 200)
            self.assertTrue(all(value == 0 for value in (await self.stats()).values()))

    async def test_latency_and_custom_server_failure(self):
        await self.reset(latency_ms=200, failure_every_n=1, failure_status=503)
        started = time.monotonic()
        response = await self.annotate()
        self.assertGreaterEqual(time.monotonic() - started, 0.18)
        self.assertEqual(response.status, 503)
        self.assertEqual((await response.json())["error"]["code"], "server_error")
        self.assertNotIn("Retry-After", response.headers)
        self.assertEqual((await self.stats())["server_error_calls"], 1)

    async def test_capacity_rejections_are_billed_and_do_not_advance_failure_schedule(self):
        await self.reset(latency_ms=600, failure_every_n=2, in_flight_capacity=2)
        tasks = [asyncio.create_task(self.annotate()) for _ in range(2)]
        try:
            await self.wait_until(lambda s: s["current_in_flight"] == 2)
            rejected = await self.annotate()
            self.assertEqual(rejected.status, 429)
            self.assertEqual((await rejected.json())["error"]["code"], "over_capacity")
            self.assertNotIn("Retry-After", rejected.headers)
            self.assertFalse(any(task.done() for task in tasks))
            reset = await self.request("POST", "/v1/reset", json={"latency_ms": 0})
            self.assertEqual(reset.status, 409)
            responses = await asyncio.gather(*tasks)
        finally:
            # Drain requests even if an assertion fails, before teardown resets state.
            await asyncio.gather(*tasks, return_exceptions=True)
        self.assertEqual(sorted(r.status for r in responses), [200, 500])
        self.assertEqual((await self.annotate()).status, 200)
        counters = await self.stats()
        for key, expected in {
            "billed_calls": 4,
            "over_capacity_calls": 1,
            "server_error_calls": 1,
            "max_in_flight": 2,
            "current_in_flight": 0,
        }.items():
            self.assertEqual(counters[key], expected, key)

    async def test_jitter_sequence_replays_after_reset(self):
        patch = {
            "latency_mode": "jitter",
            "latency_jitter_min_ms": 30,
            "latency_jitter_max_ms": 90,
            "latency_seed": 123,
            "failure_every_n": 0,
        }
        sequences = []
        for _ in range(2):
            await self.reset(**patch)
            sequence = []
            for _ in range(6):
                started = time.monotonic()
                response = await self.annotate()
                self.assertEqual(response.status, 200)
                delay = (await response.json())["meta"]["latency_ms"]
                self.assertGreaterEqual(delay, 30)
                self.assertLessEqual(delay, 90)
                self.assertGreaterEqual(time.monotonic() - started, delay / 1000 - 0.01)
                sequence.append(delay)
            sequences.append(sequence)
        self.assertEqual(sequences[0], sequences[1])
        self.assertGreater(len(set(sequences[0])), 1)

    async def test_invalid_reset_is_atomic(self):
        patches = [
            {"unknown": 1},
            {"latency_ms": -1},
            {"in_flight_capacity": 0},
            {"failure_every_n": True},
            {"failure_status": 400},
            {"latency_mode": "other"},
            {"latency_jitter_min_ms": 300},
            [],
            None,
        ]
        await self.reset(latency_ms=0, failure_every_n=0)
        self.assertEqual((await self.annotate()).status, 200)
        before = await self.stats()
        for patch in patches:
            with self.subTest(patch=patch):
                response = await self.request(
                    "POST",
                    "/v1/reset",
                    data=json.dumps(patch),
                    headers={"Content-Type": "application/json"},
                )
                self.assertEqual(response.status, 400)
                self.assertEqual((await response.json())["error"]["code"], "invalid_request")
                self.assertEqual(await self.stats(), before)

    async def test_disconnect_releases_slot_before_latency_expires(self):
        await self.reset(latency_ms=3000, failure_every_n=0, in_flight_capacity=1)
        task = asyncio.create_task(self.annotate())
        try:
            await self.wait_until(lambda s: s["current_in_flight"] == 1)
        finally:
            # Cancelling an outstanding ClientSession request closes its connection.
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        counters = await self.wait_until(lambda s: s["current_in_flight"] == 0, timeout=1)
        self.assertEqual(counters["billed_calls"], 1)
        self.assertEqual(counters["over_capacity_calls"], 0)
        self.assertEqual(counters["server_error_calls"], 0)
        await self.reset(latency_ms=0)
        self.assertEqual((await self.annotate()).status, 200)


if __name__ == "__main__":
    unittest.main()
