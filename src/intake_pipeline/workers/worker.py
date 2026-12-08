"""One independently running worker: claim, extract, annotate, and commit."""

import asyncio
import base64
import json
import logging
import os
import random
import socket
from uuid import uuid4

import aiohttp
import psycopg

from intake_pipeline.processing.extract import ContentError, extract
from intake_pipeline.storage import db

LOG = logging.getLogger(__name__)
HTTP_TIMEOUT = 2
HEARTBEAT_SECONDS = 1
POLL_SECONDS = 0.5


async def heartbeat(item: dict):
    while True:
        await asyncio.sleep(HEARTBEAT_SECONDS)
        if not await db.renew(item):
            raise db.LostLease()


async def annotate(session: aiohttp.ClientSession, item: dict):
    """Return an annotation or a structured error and whether it can be retried."""
    url = os.getenv("STUB_URL", "http://127.0.0.1:8080").rstrip("/")
    uncertain = False
    try:
        try:
            async with session.post(
                url + "/v1/annotate",
                json={"content_b64": base64.b64encode(item["content"]).decode("ascii")},
            ) as response:
                # Consume the response before releasing the shared capacity slot.
                body = await response.read()
                if response.status != 200:
                    retryable = response.status == 429 or 500 <= response.status <= 599
                    code = (
                        "over_capacity"
                        if response.status == 429
                        else "server_error"
                        if 500 <= response.status <= 599
                        else "annotation_invalid_request"
                        if response.status == 400
                        else "annotation_http_error"
                    )
                    return (
                        None,
                        {
                            "code": code,
                            "http_status": response.status,
                            "message": "Annotation service returned an error",
                        },
                        retryable,
                    )
                try:
                    payload = json.loads(body)
                    annotation = payload["annotation"]
                    if (
                        not isinstance(annotation, dict)
                        or annotation.get("sha256") != item["sha256"]
                    ):
                        raise ValueError("Annotation content hash does not match")
                except (ValueError, KeyError, TypeError) as exc:
                    return (
                        None,
                        {"code": "invalid_annotation", "message": str(exc), "http_status": 200},
                        False,
                    )
                return annotation, None, False
        except (aiohttp.ClientError, TimeoutError) as exc:
            uncertain = True
            return (
                None,
                {
                    "code": "annotation_timeout"
                    if isinstance(exc, TimeoutError)
                    else "annotation_connection_error",
                    "message": "Annotation request did not return a complete response",
                },
                True,
            )
        except asyncio.CancelledError:
            uncertain = True
            raise
    finally:
        await db.release_annotation(item, uncertain=uncertain)


async def process(session: aiohttp.ClientSession, item: dict):
    await db.start_processing(item)
    try:
        text = extract(item["content"], item["extension"])
    except ContentError as exc:
        await db.finish(item, exc.state, error=exc.error)
        return
    try:
        while (attempt := await db.reserve_annotation(item)) is None:
            await asyncio.sleep(0.1)
    except db.AttemptsExhausted:
        await db.finish(
            item,
            "failed",
            text=text,
            error={
                "code": "annotation_retries_exhausted",
                "message": "Attempt budget exhausted; last attempt may have had an uncertain outcome",
            },
        )
        return
    annotation, error, retryable = await annotate(session, item)
    await db.record_response(
        item, attempt, 200 if error is None else error.get("http_status"), error
    )
    if error is None:
        await db.finish(item, "succeeded", text=text, annotation=annotation)
    elif retryable and attempt < db.MAX_ATTEMPTS:
        delay = random.uniform(0.25, min(2.0, 0.25 * 2 ** (attempt - 1)))
        await db.finish(item, "pending", text=text, error=error, delay=delay)
    else:
        if retryable:
            error = {**error, "last_cause": error["code"], "code": "annotation_retries_exhausted"}
        await db.finish(item, "failed", text=text, error=error)


async def process_with_lease(session: aiohttp.ClientSession, item: dict):
    """Cancel work if heartbeat renewal fails; always drain both child tasks."""
    work = asyncio.create_task(process(session, item))
    renewal = asyncio.create_task(heartbeat(item))
    try:
        done, _ = await asyncio.wait((work, renewal), return_when=asyncio.FIRST_COMPLETED)
        if work in done:
            await work
        else:
            await renewal  # Raises LostLease or a database error.
    finally:
        work.cancel()
        renewal.cancel()
        await asyncio.gather(work, renewal, return_exceptions=True)


async def run():
    worker_id = f"{socket.gethostname()}:{os.getpid()}:{uuid4()}"
    timeout = aiohttp.ClientTimeout(total=HTTP_TIMEOUT)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        while True:
            try:
                item = await db.claim(worker_id)
                if item is None:
                    await asyncio.sleep(POLL_SECONDS)
                    continue
                await process_with_lease(session, item)
            except db.LostLease:
                LOG.warning("Lease lost; stopped processing stale claim")
            except psycopg.Error:
                # Do not overwrite state on uncertain DB outcomes. Lease expiry recovers it.
                LOG.exception("Database operation failed; durable ownership will recover work")
                await asyncio.sleep(POLL_SECONDS)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(run())
