"""M1 acceptance tests against an idle Compose stack (no M2 fault injection).

Start ./intake up, then set INTAKE_INTEGRATION=1. Tests use temporary corpora and
unique tenants, but reset the shared stub: do not run alongside other submissions.
"""

import asyncio
import json
import os
import shutil
import sys
import tempfile
import time
import unittest
from pathlib import Path
from uuid import UUID, uuid4

import aiohttp

ROOT = Path(__file__).resolve().parents[1]
STUB_URL = os.getenv("STUB_URL", "http://127.0.0.1:8080").rstrip("/")


@unittest.skipUnless(
    os.getenv("INTAKE_INTEGRATION") == "1", "Set INTAKE_INTEGRATION=1 with Compose up"
)
class PipelineTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.client = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5))
        self.addAsyncCleanup(self.client.close)
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        self.tenant = "m1-" + uuid4().hex
        await self.reset_stub()
        self.addAsyncCleanup(self.reset_stub)

    async def reset_stub(self, **patch):
        config = {
            "latency_mode": "fixed",
            "latency_ms": 150,
            "failure_every_n": 7,
            "failure_status": 500,
            "in_flight_capacity": 2,
            **patch,
        }
        async with self.client.post(STUB_URL + "/v1/reset", json=config) as response:
            self.assertEqual(response.status, 200, await response.text())

    async def stats(self):
        async with self.client.get(STUB_URL + "/v1/stats") as response:
            self.assertEqual(response.status, 200)
            return await response.json()

    async def cli(self, *args, success=True):
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            str(ROOT / "intake"),
            *map(str, args),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=15)
        except TimeoutError:
            process.kill()
            await process.wait()
            raise
        if success:
            self.assertEqual(process.returncode, 0, stderr.decode())
            return json.loads(stdout)
        self.assertNotEqual(process.returncode, 0)
        self.assertEqual(stdout, b"")
        return json.loads(stderr)

    async def corpus(self, tenant, seed=42):
        path = self.directory / tenant
        await self.cli("corpus", "--seed", seed, "--size", 50, "--tenant", tenant, "--out", path)
        return path

    async def wait_run(self, run_id, tenant):
        deadline = time.monotonic() + 90
        incremental = False
        concurrent = False
        while time.monotonic() < deadline:
            status = await self.cli("status", "--run", run_id)
            concurrent |= status["states"]["processing"] >= 2
            if status["states"]["succeeded"] and not status["terminal"]:
                rows = await self.cli(
                    "items", "--tenant", tenant, "--run", run_id, "--state", "succeeded"
                )
                self.assertTrue(rows)
                incremental = True
            if status["terminal"]:
                return status, incremental, concurrent
            await asyncio.sleep(0.1)
        self.fail(f"Run did not terminate: {status}")

    async def test_end_to_end_queries_isolation_and_repeated_content(self):
        path = await self.corpus(self.tenant)
        manifest = json.loads((path / "manifest.json").read_bytes())
        original_bytes = {
            e["path"]: (path / "files" / e["path"]).read_bytes() for e in manifest["files"]
        }
        first = await self.cli("submit", "--corpus", path, "--tenant", self.tenant)
        status, incremental, concurrent = await self.wait_run(first["run_id"], self.tenant)
        self.assertTrue(incremental, "Results must be queryable before the run finishes")
        self.assertTrue(concurrent, "Multiple items must process at once")
        self.assertEqual(status["states"]["succeeded"], 48)
        self.assertEqual(status["states"]["empty_content"], 1)
        self.assertEqual(status["states"]["decode_failed"], 1)
        rows = await self.cli("items", "--tenant", self.tenant, "--run", first["run_id"])
        self.assertEqual(len(rows), 50)
        for entry, row in zip(manifest["files"], rows):
            UUID(row["item_id"])
            self.assertEqual(row["tenant"], self.tenant)
            self.assertEqual(row["run_id"], first["run_id"])
            for field in ("sha256", "bytes", "extension"):
                self.assertEqual(row[field], entry[field])
            self.assertEqual(row["source_path"], entry["path"])
            self.assertEqual(row["corpus_id"], manifest["corpus_id"])
            if entry["edge_case"]:
                self.assertEqual(row["state"], entry["expected_outcome"])
                self.assertEqual(row["attempts"], 0)
                self.assertIsNotNone(row["error"])
                self.assertIsNone(row["annotation"])
            else:
                self.assertEqual(row["state"], "succeeded")
                self.assertEqual(row["annotation"]["sha256"], row["sha256"])
                expected = (
                    None if entry["extension"] == "png" else original_bytes[entry["path"]].decode()
                )
                self.assertEqual(row["extracted_text"], expected)
                self.assertIsNone(row["error"])
        single = await self.cli("item", "--tenant", self.tenant, "--id", rows[0]["item_id"])
        self.assertEqual(single, rows[0])
        for args in [
            ("item", "--tenant", self.tenant + "-other", "--id", rows[0]["item_id"]),
            ("items", "--tenant", self.tenant + "-other", "--run", first["run_id"]),
        ]:
            self.assertEqual((await self.cli(*args, success=False))["error"]["code"], "not_found")
        # A second run gets new item identities; bytes survive deleting the source directory.
        repeat = await self.cli("submit", "--corpus", path, "--tenant", self.tenant)
        shutil.rmtree(path)
        await self.wait_run(repeat["run_id"], self.tenant)
        repeated = await self.cli("items", "--tenant", self.tenant, "--run", repeat["run_id"])
        self.assertNotEqual(first["run_id"], repeat["run_id"])
        self.assertFalse({r["item_id"] for r in rows} & {r["item_id"] for r in repeated})
        self.assertEqual([r["sha256"] for r in rows], [r["sha256"] for r in repeated])
        # Another tenant submits identical content; every item gets a fresh annotation request.
        other_tenant = self.tenant + "-other"
        other_path = await self.corpus(other_tenant)
        other = await self.cli("submit", "--corpus", other_path, "--tenant", other_tenant)
        await self.wait_run(other["run_id"], other_tenant)
        other_rows = await self.cli("items", "--tenant", other_tenant, "--run", other["run_id"])
        all_rows = rows + repeated + other_rows
        self.assertEqual(sum(r["state"] == "succeeded" for r in all_rows), 144)
        stats = await self.stats()
        self.assertEqual(stats["billed_calls"], sum(r["attempts"] for r in all_rows))
        self.assertEqual(stats["successful_calls"], 144)
        self.assertGreater(stats["server_error_calls"], 0)
        self.assertLessEqual(stats["max_in_flight"], 2)
        self.assertEqual(stats["over_capacity_calls"], 0)

    async def test_retry_exhaustion_is_terminal(self):
        await self.reset_stub(latency_ms=0, failure_every_n=1)
        path = await self.corpus(self.tenant, seed=43)
        run = await self.cli("submit", "--corpus", path, "--tenant", self.tenant)
        status, _, _ = await self.wait_run(run["run_id"], self.tenant)
        self.assertEqual(status["states"]["failed"], 48)
        rows = await self.cli(
            "items", "--tenant", self.tenant, "--run", run["run_id"], "--state", "failed"
        )
        for row in rows:
            self.assertEqual(row["attempts"], 5)
            self.assertEqual(row["error"]["code"], "annotation_retries_exhausted")
            self.assertEqual(row["error"]["last_cause"], "server_error")
        self.assertEqual((await self.stats())["billed_calls"], 240)

    async def test_rejects_manifest_mismatch_and_changed_bytes(self):
        path = await self.corpus(self.tenant)
        await self.cli("submit", "--corpus", path, "--tenant", "wrong-tenant", success=False)
        (path / "files/document-0000.txt").write_bytes(b"tampered")
        await self.cli("submit", "--corpus", path, "--tenant", self.tenant, success=False)
        self.assertEqual((await self.stats())["billed_calls"], 0)


if __name__ == "__main__":
    unittest.main()
