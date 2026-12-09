"""Database ownership checks; opt in against an idle local Compose stack."""

import os
import unittest
from uuid import uuid4

from intake_pipeline.storage import db


@unittest.skipUnless(
    os.getenv("INTAKE_INTEGRATION") == "1", "Set INTAKE_INTEGRATION=1 with Compose up"
)
class LeaseTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tenant = "lease-test-" + uuid4().hex
        self.item = {"tenant": self.tenant, "item_id": uuid4(), "owner_token": uuid4()}
        async with await db.connect() as conn:
            await conn.execute("INSERT INTO tenants (tenant) VALUES (%s)", (self.tenant,))
            run_id = uuid4()
            await conn.execute(
                "INSERT INTO runs VALUES (%s,%s,'lease-test',DEFAULT)", (run_id, self.tenant)
            )
            await conn.execute(
                """
                INSERT INTO items (item_id,tenant,run_id,corpus_id,source_path,extension,
                    sha256,bytes,content,ordinal,state,owner_token,lease_until)
                VALUES (%s,%s,%s,'lease-test','fixture.txt','txt','fixture',1,%s,0,
                    'processing',%s,clock_timestamp() + interval '60 seconds')
            """,
                (self.item["item_id"], self.tenant, run_id, b"x", self.item["owner_token"]),
            )
            await conn.execute(
                "INSERT INTO work_claims (owner_token,tenant,item_id,worker_id) VALUES (%s,%s,%s,'test')",
                (self.item["owner_token"], self.tenant, self.item["item_id"]),
            )
        # Keep real workers away from this fixture, including when we expire its lease.
        self.guard = await db.connect()
        await self.guard.execute("SELECT 1 FROM tenants WHERE tenant=%s FOR UPDATE", (self.tenant,))
        self.addAsyncCleanup(self.cleanup_fixture)

    async def cleanup_fixture(self):
        async with await db.connect() as conn:
            await conn.execute("DELETE FROM items WHERE tenant=%s", (self.tenant,))
            await conn.execute("DELETE FROM runs WHERE tenant=%s", (self.tenant,))
        await self.guard.rollback()
        await self.guard.close()
        async with await db.connect() as conn:
            await conn.execute("DELETE FROM tenants WHERE tenant=%s", (self.tenant,))

    async def test_renewal_keeps_ownership_and_extends_live_lease(self):
        async with await db.connect() as conn:
            await conn.execute(
                """
                UPDATE items SET lease_until=clock_timestamp()+interval '2 seconds'
                WHERE tenant=%s
            """,
                (self.tenant,),
            )
        self.assertTrue(await db.renew(self.item))
        async with await db.connect() as conn:
            cursor = await conn.execute(
                """
                SELECT owner_token, lease_until > clock_timestamp()+interval '3 seconds' AS renewed
                FROM items WHERE tenant=%s
            """,
                (self.tenant,),
            )
            row = await cursor.fetchone()
        self.assertTrue(row["renewed"])
        self.assertEqual(row["owner_token"], self.item["owner_token"])

    async def test_expired_lease_cannot_be_renewed_or_write_results(self):
        async with await db.connect() as conn:
            await conn.execute(
                "UPDATE items SET lease_until='epoch' WHERE tenant=%s", (self.tenant,)
            )
        self.assertFalse(await db.renew(self.item))
        with self.assertRaises(db.LostLease):
            await db.finish(self.item, "succeeded")

    async def test_old_token_cannot_write_or_reserve_after_reassignment(self):
        async with await db.connect() as conn:
            await conn.execute(
                "UPDATE items SET owner_token=%s WHERE tenant=%s", (uuid4(), self.tenant)
            )
        self.assertFalse(await db.renew(self.item))
        with self.assertRaises(db.LostLease):
            await db.finish(self.item, "succeeded")
        with self.assertRaises(db.LostLease):
            await db.reserve_annotation(self.item)


    async def test_finish_records_claim_completion_with_item_transition(self):
        await db.finish(self.item, "succeeded", text="x")
        async with await db.connect() as conn:
            cursor = await conn.execute(
                """SELECT i.state,c.finished_at FROM items i JOIN work_claims c
                   ON i.item_id=c.item_id WHERE i.tenant=%s""", (self.tenant,),
            )
            row = await cursor.fetchone()
        self.assertEqual(row["state"], "succeeded")
        self.assertIsNotNone(row["finished_at"])

    async def test_retry_finishes_claim_but_expired_owner_cannot(self):
        async with await db.connect() as conn:
            await conn.execute("UPDATE items SET lease_until='epoch' WHERE tenant=%s", (self.tenant,))
        with self.assertRaises(db.LostLease):
            await db.finish(self.item, "pending", delay=1)
        async with await db.connect() as conn:
            cursor = await conn.execute(
                "SELECT finished_at FROM work_claims WHERE tenant=%s", (self.tenant,),
            )
            self.assertIsNone((await cursor.fetchone())["finished_at"])
            await conn.execute(
                "UPDATE items SET lease_until=clock_timestamp()+interval '60 seconds' WHERE tenant=%s",
                (self.tenant,),
            )
        await db.finish(self.item, "pending", delay=1)
        async with await db.connect() as conn:
            cursor = await conn.execute(
                "SELECT finished_at FROM work_claims WHERE tenant=%s", (self.tenant,),
            )
            self.assertIsNotNone((await cursor.fetchone())["finished_at"])
