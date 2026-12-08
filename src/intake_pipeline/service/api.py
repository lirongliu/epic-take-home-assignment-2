"""Submission and tenant-scoped queries used directly by the CLI."""

import hashlib
import json
from pathlib import Path
from uuid import UUID, uuid4

from intake_pipeline.corpus.generator import canonical_json
from intake_pipeline.storage.db import ITEM_FIELDS, STATES, connect


class NotFound(Exception):
    """Same response for absent records and records belonging to another tenant."""


def identifier(value: str) -> UUID:
    try:
        return UUID(value)
    except ValueError:
        raise NotFound("Not found") from None


def read_corpus(directory: Path, tenant: str):
    """Snapshot and validate the submitted bytes before starting a transaction.

    Manifest metadata is checked, but its expected outcomes never drive processing.
    The CLI tenant is authoritative; a mismatched manifest is rejected.
    """
    manifest = json.loads((directory / "manifest.json").read_bytes())
    if not isinstance(manifest, dict):
        raise TypeError("Manifest must be an object")
    digest = manifest.pop("digest", None)
    if digest != hashlib.sha256(canonical_json(manifest)).hexdigest():
        raise ValueError("Manifest digest does not match")
    if not tenant.strip() or manifest.get("arguments", {}).get("tenant") != tenant:
        raise ValueError("Manifest tenant does not match the trusted tenant context")
    entries = manifest.get("files")
    if not isinstance(entries, list) or not entries:
        raise ValueError("Manifest files must be a non-empty list")
    root = directory / "files"
    if root.is_symlink() or not root.is_dir():
        raise ValueError("Corpus files directory must be a real directory")
    disk = list(root.rglob("*"))
    if any(path.is_symlink() for path in disk):
        raise ValueError("Corpus symlinks are not supported")
    seen, snapshots = set(), []
    for entry in entries:
        name = entry["path"]
        relative = Path(name)
        if relative.is_absolute() or ".." in relative.parts or str(relative) != name:
            raise ValueError("Invalid corpus path")
        if name in seen:
            raise ValueError("Duplicate manifest path")
        seen.add(name)
        data = (root / relative).read_bytes()
        sha256 = hashlib.sha256(data).hexdigest()
        extension = relative.suffix.lstrip(".").lower()
        if sha256 != entry["sha256"] or len(data) != entry["bytes"]:
            raise ValueError(f"Corpus bytes do not match manifest: {name}")
        if extension != entry["extension"]:
            raise ValueError(f"Corpus extension does not match manifest: {name}")
        snapshots.append((name, extension, sha256, data))
    if seen != {str(path.relative_to(root)) for path in disk if path.is_file()}:
        raise ValueError("Corpus files do not match manifest inventory")
    return manifest["corpus_id"], snapshots


async def submit(directory: Path, tenant: str):
    corpus_id, snapshots = read_corpus(directory, tenant)
    run_id = uuid4()
    async with await connect() as conn:
        await conn.execute(
            "INSERT INTO tenants (tenant) VALUES (%s) ON CONFLICT DO NOTHING", (tenant,)
        )
        await conn.execute(
            "INSERT INTO runs (run_id, tenant, corpus_id) VALUES (%s,%s,%s)",
            (run_id, tenant, corpus_id),
        )
        async with conn.cursor() as cursor:
            await cursor.executemany(
                """
                INSERT INTO items (item_id, tenant, run_id, corpus_id, source_path,
                                   extension, sha256, bytes, content, ordinal)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            """,
                [
                    (uuid4(), tenant, run_id, corpus_id, name, ext, sha, len(data), data, index)
                    for index, (name, ext, sha, data) in enumerate(snapshots)
                ],
            )
    return {"run_id": run_id, "tenant": tenant, "items": len(snapshots)}


async def status(run_id: str):
    """The fixed status command has no tenant argument; return progress only."""
    async with await connect() as conn:
        cursor = await conn.execute(
            "SELECT tenant FROM runs WHERE run_id=%s", (identifier(run_id),)
        )
        run = await cursor.fetchone()
        if run is None:
            raise NotFound("Not found")
        cursor = await conn.execute(
            """
            SELECT state, count(*) AS count FROM items WHERE tenant=%s AND run_id=%s GROUP BY state
        """,
            (run["tenant"], identifier(run_id)),
        )
        states = dict.fromkeys(STATES, 0)
        states.update({row["state"]: row["count"] for row in await cursor.fetchall()})
    return {
        "run_id": run_id,
        "tenant": run["tenant"],
        "states": states,
        "terminal": states["pending"] + states["processing"] == 0,
    }


async def item(tenant: str, item_id: str):
    async with await connect() as conn:
        cursor = await conn.execute(
            f"SELECT {ITEM_FIELDS} FROM items WHERE tenant=%s AND item_id=%s",
            (tenant, identifier(item_id)),
        )
        result = await cursor.fetchone()
        if result is None:
            raise NotFound("Not found")
        return result


async def items(tenant: str, run_id: str, state: str | None = None):
    if state is not None and state not in STATES:
        raise ValueError("Unknown state")
    async with await connect() as conn:
        cursor = await conn.execute(
            "SELECT 1 FROM runs WHERE tenant=%s AND run_id=%s", (tenant, identifier(run_id))
        )
        if await cursor.fetchone() is None:
            raise NotFound("Not found")
        query = f"SELECT {ITEM_FIELDS} FROM items WHERE tenant=%s AND run_id=%s"
        params = [tenant, identifier(run_id)]
        if state is not None:
            query += " AND state=%s"
            params.append(state)
        cursor = await conn.execute(query + " ORDER BY ordinal", params)
        return await cursor.fetchall()
