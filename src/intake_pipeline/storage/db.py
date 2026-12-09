"""Plain SQL for durable claims, renewable leases, and annotation permits."""

import os
from uuid import uuid4

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

LEASE_SECONDS = 4
MAX_ATTEMPTS = 5
STATES = ("pending", "processing", "succeeded", "empty_content", "decode_failed", "failed")
ITEM_FIELDS = """item_id, run_id, tenant, corpus_id, source_path, extension, sha256,
    bytes, state, extracted_text, annotation, error, attempts, claims, updated_at"""


async def connect():
    """Each short operation owns its connection and transaction; no ORM or pool."""
    return await psycopg.AsyncConnection.connect(
        os.getenv("DATABASE_URL", "postgresql://intake:intake@127.0.0.1:55432/intake"),
        row_factory=dict_row,
        connect_timeout=5,
        options="-c statement_timeout=4000 -c lock_timeout=2000",
    )


async def claim(worker_id: str):
    """Choose a tenant fairly, then atomically claim ready or abandoned work."""
    async with await connect() as conn:
        cursor = await conn.execute("""
            SELECT t.tenant FROM tenants t WHERE EXISTS (
                SELECT 1 FROM items i WHERE i.tenant=t.tenant AND
                ((i.state='pending' AND i.next_attempt_at <= clock_timestamp()) OR
                 (i.state='processing' AND i.lease_until <= clock_timestamp())))
            ORDER BY EXISTS (
                SELECT 1 FROM items abandoned WHERE abandoned.tenant=t.tenant
                    AND abandoned.state='processing'
                    AND abandoned.lease_until <= clock_timestamp()) DESC,
                t.last_claimed, t.tenant FOR UPDATE OF t SKIP LOCKED LIMIT 1
        """)
        tenant = await cursor.fetchone()
        if tenant is None:
            return None
        cursor = await conn.execute(
            """
            SELECT item_id FROM items WHERE tenant=%s AND
                ((state='pending' AND next_attempt_at <= clock_timestamp()) OR
                 (state='processing' AND lease_until <= clock_timestamp()))
            ORDER BY (state='processing') DESC, lease_until NULLS LAST,
                next_attempt_at, ordinal FOR UPDATE SKIP LOCKED LIMIT 1
        """,
            (tenant["tenant"],),
        )
        row = await cursor.fetchone()
        if row is None:
            return None
        token = uuid4()
        cursor = await conn.execute(
            """
            UPDATE items SET state='processing', owner_token=%s, worker_id=%s,
                lease_until=clock_timestamp() + %s * interval '1 second',
                claims=claims+1, updated_at=clock_timestamp()
            WHERE tenant=%s AND item_id=%s RETURNING *
        """,
            (token, worker_id, LEASE_SECONDS, tenant["tenant"], row["item_id"]),
        )
        item = await cursor.fetchone()
        await conn.execute(
            "INSERT INTO work_claims (owner_token,tenant,item_id,worker_id) VALUES (%s,%s,%s,%s)",
            (token, item["tenant"], item["item_id"], worker_id),
        )
        await conn.execute(
            "UPDATE tenants SET last_claimed=clock_timestamp() WHERE tenant=%s", (tenant["tenant"],)
        )
        return item


async def start_processing(item: dict):
    async with await connect() as conn:
        await conn.execute(
            """UPDATE work_claims SET processing_started_at=clock_timestamp()
               WHERE tenant=%s AND item_id=%s AND owner_token=%s""",
            (item["tenant"], item["item_id"], item["owner_token"]),
        )


async def renew(item: dict) -> bool:
    """Expired ownership cannot be resurrected, even if nobody has reclaimed it."""
    async with await connect() as conn:
        cursor = await conn.execute(
            """
            UPDATE items SET lease_until=clock_timestamp() + %s * interval '1 second'
            WHERE tenant=%s AND item_id=%s AND owner_token=%s AND state='processing'
                AND lease_until > clock_timestamp()
        """,
            (LEASE_SECONDS, item["tenant"], item["item_id"], item["owner_token"]),
        )
        if cursor.rowcount != 1:
            return False
        await conn.execute(
            """
            UPDATE annotation_slots SET lease_until=clock_timestamp() + %s * interval '1 second'
            WHERE owner_token=%s AND lease_until > clock_timestamp()
        """,
            (LEASE_SECONDS, item["owner_token"]),
        )
        return True


async def reserve_annotation(item: dict) -> int | None:
    """Reserve one of two shared slots and persist the attempt before HTTP I/O.

    A recorded attempt may be unbilled if the worker dies before sending. Conversely,
    a billed call may lack a recorded response. No exactly-once claim is made.
    """
    async with await connect() as conn:
        cursor = await conn.execute(
            """
            SELECT attempts FROM items WHERE tenant=%s AND item_id=%s AND owner_token=%s
                AND state='processing' AND lease_until > clock_timestamp() FOR UPDATE
        """,
            (item["tenant"], item["item_id"], item["owner_token"]),
        )
        row = await cursor.fetchone()
        if row is None:
            raise LostLease()
        if row["attempts"] >= MAX_ATTEMPTS:
            raise AttemptsExhausted()
        cursor = await conn.execute("""
            SELECT slot_id FROM annotation_slots WHERE lease_until <= clock_timestamp()
            ORDER BY slot_id FOR UPDATE SKIP LOCKED LIMIT 1
        """)
        slot = await cursor.fetchone()
        if slot is None:
            return None
        await conn.execute(
            """
            UPDATE annotation_slots SET owner_token=%s,
                lease_until=clock_timestamp() + %s * interval '1 second' WHERE slot_id=%s
        """,
            (item["owner_token"], LEASE_SECONDS, slot["slot_id"]),
        )
        await conn.execute(
            """
            UPDATE items SET attempts=attempts+1, updated_at=clock_timestamp()
            WHERE tenant=%s AND item_id=%s AND owner_token=%s
        """,
            (item["tenant"], item["item_id"], item["owner_token"]),
        )
        await conn.execute(
            """INSERT INTO annotation_attempts (tenant,item_id,attempt,owner_token)
               VALUES (%s,%s,%s,%s)""",
            (item["tenant"], item["item_id"], row["attempts"] + 1, item["owner_token"]),
        )
        return row["attempts"] + 1


async def record_response(item: dict, attempt: int, status: int | None, error):
    """Record what this attempt observed; NULL HTTP status remains billing-unknown."""
    async with await connect() as conn:
        await conn.execute(
            """UPDATE annotation_attempts SET finished_at=clock_timestamp(), http_status=%s,
                   error=%s WHERE tenant=%s AND item_id=%s AND attempt=%s AND owner_token=%s""",
            (
                status,
                Jsonb(error) if error else None,
                item["tenant"],
                item["item_id"],
                attempt,
                item["owner_token"],
            ),
        )


async def release_annotation(item: dict, uncertain: bool = False):
    """On uncertain HTTP outcomes, allow a second for server disconnect cleanup."""
    async with await connect() as conn:
        await conn.execute(
            """
            UPDATE annotation_slots SET owner_token=NULL,
                lease_until=clock_timestamp() + %s * interval '1 second' WHERE owner_token=%s
        """,
            (1 if uncertain else 0, item["owner_token"]),
        )


async def finish(item: dict, state: str, *, text=None, annotation=None, error=None, delay=0):
    """Commit results or schedule a retry only while this claim still owns the item."""
    async with await connect() as conn:
        cursor = await conn.execute(
            """
            UPDATE items SET state=%s, extracted_text=%s, annotation=%s, error=%s,
                next_attempt_at=clock_timestamp() + %s * interval '1 second',
                owner_token=NULL, worker_id=NULL, lease_until=NULL, updated_at=clock_timestamp()
            WHERE tenant=%s AND item_id=%s AND owner_token=%s AND state='processing'
                AND lease_until > clock_timestamp()
        """,
            (
                state,
                text,
                Jsonb(annotation) if annotation is not None else None,
                Jsonb(error) if error is not None else None,
                delay,
                item["tenant"],
                item["item_id"],
                item["owner_token"],
            ),
        )
        if cursor.rowcount != 1:
            raise LostLease()
        # Completion of ownership and the item transition commit together, including retries.
        await conn.execute(
            """UPDATE work_claims SET finished_at=clock_timestamp()
               WHERE tenant=%s AND item_id=%s AND owner_token=%s""",
            (item["tenant"], item["item_id"], item["owner_token"]),
        )
        if state == "pending":
            await conn.execute(
                """UPDATE annotation_attempts a SET retry_delay=%s, retry_at=i.next_attempt_at
                   FROM items i WHERE i.tenant=a.tenant AND i.item_id=a.item_id
                   AND a.tenant=%s AND a.item_id=%s AND a.owner_token=%s""",
                (delay, item["tenant"], item["item_id"], item["owner_token"]),
            )


class LostLease(Exception):
    """The worker must stop; another claim may already own the item."""


class AttemptsExhausted(Exception):
    """The durable annotation-attempt budget has been consumed."""
