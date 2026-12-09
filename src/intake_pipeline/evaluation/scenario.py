"""The required M2 control/fault pair, run locally and recorded without hiding failures."""

import asyncio
import json
import os
import tempfile
import time
import traceback
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import aiohttp

from intake_pipeline.corpus.generator import generate
from intake_pipeline.evaluation.checks import evaluate
from intake_pipeline.service import api, environment
from intake_pipeline.storage import db
from intake_pipeline.workers.worker import HEARTBEAT_SECONDS, HTTP_TIMEOUT, POLL_SECONDS

# Each tuple is (tenant, corpus seed, item count); both executions reuse these corpora.
PROFILE = [("tenant-a", 42, 500), ("tenant-b", 43, 400)]
STUB_CONFIG = {
    "latency_mode": "fixed",
    "latency_ms": 150,
    "latency_jitter_min_ms": 50,
    "latency_jitter_max_ms": 250,
    "latency_seed": 20260803,
    "failure_every_n": 7,
    "failure_status": 500,
    "in_flight_capacity": 2,
}
WATCHDOG_SECONDS = 300


def now():
    return datetime.now(UTC)


def save(path: Path, value):
    path.write_text(json.dumps(value, indent=2, default=str) + "\n")


def unfinished(status):
    return status["states"]["pending"] + status["states"]["processing"]


async def progress(runs):
    return [await api.status(str(run["run_id"])) for run in runs]


async def stub_request(session, method, endpoint, **kwargs):
    # Compose's published port is authoritative for this harness; worker traffic stays internal.
    url = f"http://127.0.0.1:{os.getenv('STUB_PORT', '8080')}"
    async with session.request(method, url + endpoint, **kwargs) as response:
        response.raise_for_status()
        return await response.json()


async def kill_owned_worker(runs, workers):
    """Kill a worker that owns unfinished work, or return None to try again later.

    Selection does not lock or pause the worker. A selection/kill race is checked
    afterward using durable claim completion and takeover records.
    """
    before = await progress(runs)
    by_host = {w["hostname"]: w for w in workers if w["running"]}
    async with await db.connect() as conn:
        cursor = await conn.execute(
            """
            SELECT i.item_id,i.tenant,i.run_id,i.state,i.worker_id,i.owner_token,i.attempts
            FROM items i JOIN annotation_attempts a
                ON a.tenant=i.tenant AND a.item_id=i.item_id AND a.owner_token=i.owner_token
            WHERE i.state='processing' AND i.lease_until > clock_timestamp()
                AND a.finished_at IS NULL
                AND split_part(i.worker_id,':',1) = ANY(%s)
            ORDER BY a.started_at DESC LIMIT 1
        """,
            (list(by_host),),
        )
        item = await cursor.fetchone()
        if item is None:
            return None
        # Use the database clock for both kill dispatch and the later recovery event.
        clock = await conn.execute("SELECT clock_timestamp() AS at")
        killed_at = (await clock.fetchone())["at"]
        target = by_host[item["worker_id"].split(":", 1)[0]]
        # Kill the recorded container directly; do not reselect or delay with another inspect.
        await asyncio.to_thread(
            environment.docker, "kill", "--signal", "SIGKILL", target["container_id"], capture=True
        )
        worker = {**target, "signal": "SIGKILL"}
        clock = await conn.execute("SELECT clock_timestamp() AS at")
        confirmed_at = (await clock.fetchone())["at"]
        after = await progress(runs)
        return {
            "at": killed_at,
            "confirmed_at": confirmed_at,
            "worker": worker,
            "item": item,
            "both_active_before": all(unfinished(s) > 0 for s in before),
            "both_active_after": all(unfinished(s) > 0 for s in after),
            "progress_before": before,
            "progress_after": after,
        }


async def negative_lookups(runs, rows):
    """Return whether each cross-tenant item/run lookup correctly raises NotFound."""
    results = []
    for run in runs:
        other = "tenant-b" if run["tenant"] == "tenant-a" else "tenant-a"
        first = next(row for row in rows if row["tenant"] == run["tenant"])
        for query in (api.item(other, str(first["item_id"])), api.items(other, str(run["run_id"]))):
            try:
                await query
            except api.NotFound:
                results.append(True)
            else:
                results.append(False)
    return results


async def capture_tables():
    """Read durable ownership and HTTP-attempt history for recovery and billing checks."""
    async with await db.connect() as conn:
        claims = await conn.execute("SELECT * FROM work_claims ORDER BY claimed_at")
        claim_rows = await claims.fetchall()
        attempts = await conn.execute("SELECT * FROM annotation_attempts ORDER BY started_at")
        return claim_rows, await attempts.fetchall()


async def execute(name: str, corpora: Path, output: Path):
    """Run one control or fault execution against a freshly reset Compose stack.

    Save observations and assertion results even if execution fails. Leave the
    final stack running for inspection, including the stopped worker in a fault run.
    """
    result = {
        "name": name,
        "runs": [],
        "kill": None,
        "overlap_observed": False,
        "progress": [],
        "worker_samples": [],
        "timed_out": False,
    }
    expected = {}
    try:
        await asyncio.to_thread(environment.down)
        await asyncio.to_thread(environment.up, 4)
        result["workers_initial"] = await asyncio.to_thread(environment.workers)
        async with await db.connect() as conn:
            cursor = await conn.execute("""
                SELECT (SELECT count(*) FROM items) AS items, (SELECT count(*) FROM runs) AS runs,
                       (SELECT count(*) FROM work_claims) AS claims,
                       (SELECT count(*) FROM annotation_attempts) AS attempts
            """)
            result["empty_state"] = await cursor.fetchone()
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5)) as session:
            reset = await stub_request(session, "POST", "/v1/reset", json=STUB_CONFIG)
            result["configuration"] = {
                "stub": reset["config"],
                "workers": 4,
                "lease_seconds": db.LEASE_SECONDS,
                "heartbeat_seconds": HEARTBEAT_SECONDS,
                "poll_seconds": POLL_SECONDS,
                "http_timeout_seconds": HTTP_TIMEOUT,
                "max_attempts": db.MAX_ATTEMPTS,
                "backoff_min_seconds": 0.25,
                "backoff_cap_seconds": 2,
                "uncertain_permit_cooldown_seconds": 1,
                "watchdog_seconds": WATCHDOG_SECONDS,
            }
            result["stub_initial"] = reset["stats"]
            result["started_at"] = now()
            # Monotonic time measures elapsed duration; UTC timestamps correlate evidence.
            start = time.monotonic()
            for tenant, seed, size in PROFILE:
                directory = corpora / tenant
                submission = await api.submit(directory, tenant)
                run = {**submission, "seed": seed, "size": size}
                result["runs"].append(run)
                # Derive expected results from the corpus, independently of pipeline output.
                manifest = json.loads((directory / "manifest.json").read_bytes())
                for entry in manifest["files"]:
                    text = None
                    if not entry["edge_case"] and entry["extension"] != "png":
                        text = (directory / "files" / entry["path"]).read_text()
                    expected[(tenant, str(run["run_id"]), entry["path"])] = {
                        **entry,
                        "corpus_id": manifest["corpus_id"],
                        "extracted_text": text,
                    }
            result["submission_remaining_after"] = unfinished(
                await api.status(str(result["runs"][0]["run_id"]))
            )
            sample_at = 0
            previous = None
            while time.monotonic() - start < WATCHDOG_SECONDS:
                statuses = await progress(result["runs"])
                if statuses != previous:
                    result["progress"].append({"at": now(), "runs": statuses})
                    previous = statuses
                # Require each tenant to have completed some work and still have work left.
                overlap = all(
                    0 < unfinished(s) < size for s, (_, _, size) in zip(statuses, PROFILE)
                )
                result["overlap_observed"] |= overlap
                if name == "fault" and result["kill"] is None and overlap:
                    result["kill"] = await kill_owned_worker(
                        result["runs"], result["workers_initial"]
                    )
                # Retain container identities to detect a restarted or replacement worker.
                if time.monotonic() >= sample_at:
                    result["worker_samples"].append(
                        {"at": now(), "workers": await asyncio.to_thread(environment.workers)}
                    )
                    sample_at = time.monotonic() + 1
                if all(s["terminal"] for s in statuses):
                    break
                await asyncio.sleep(0.1)
            else:
                result["timed_out"] = True
            result["finished_at"] = now()
            result["seconds"] = time.monotonic() - start
            result["items_per_second"] = 900 / result["seconds"]
            result["stub_stats"] = await stub_request(session, "GET", "/v1/stats")
        result["worker_samples"].append(
            {"at": now(), "workers": await asyncio.to_thread(environment.workers)}
        )
        result["items"] = []
        for run in result["runs"]:
            rows = await api.items(run["tenant"], str(run["run_id"]))
            result["items"].extend(rows)
            run["states"] = (await api.status(str(run["run_id"])))["states"]
        result["claims"], result["attempts"] = await capture_tables()
        result["attempt_count"] = len(result["attempts"])
        result["retry_count"] = sum(max(0, row["attempts"] - 1) for row in result["items"])
        result["negative_lookups"] = await negative_lookups(result["runs"], result["items"])
        result["checks"] = evaluate(result, expected)
    except Exception as exc:  # noqa: BLE001 - preserve evidence and fail the scenario
        # Keep incomplete executions reviewable and return a failing scenario verdict.
        result["execution_error"] = f"{type(exc).__name__}: {exc}"
        result["traceback"] = traceback.format_exc()
        result["checks"] = [
            {"name": "execution_completed", "passed": False, "reason": result["execution_error"]}
        ]
    finally:
        try:
            logs = await asyncio.to_thread(environment.compose, "logs", "--no-color", capture=True)
            (output / f"{name}.log").write_text(logs)
        except Exception as exc:  # noqa: BLE001 - preserve evidence and fail the scenario
            result["log_capture_error"] = str(exc)
            result.setdefault("checks", []).append(
                {"name": "raw_logs_saved", "passed": False, "reason": str(exc)}
            )
        save(output / f"{name}.json", result)
    for check in result["checks"]:
        print(
            f"{name}: {'PASS' if check['passed'] else 'FAIL'} {check['name']} — {check['reason']}",
            flush=True,
        )
    return result


def billing_summary(control, fault):
    """Explain the measured billing delta without inferring individual unknown outcomes."""
    c, f = control["stub_stats"], fault["stub_stats"]
    changes = [
        f"{f[key] - c[key]:+d} {label}"
        for key, label in (
            ("successful_calls", "successful calls"),
            ("server_error_calls", "server-error calls"),
            ("over_capacity_calls", "capacity rejections"),
            ("disconnected_calls", "billed disconnects"),
        )
        if f[key] != c[key]
    ]
    explanation = (
        f"Control billed {c['billed_calls']:,}; fault billed {f['billed_calls']:,}; "
        f"delta {f['billed_calls'] - c['billed_calls']:+d}. "
        + ("The difference is " + ", ".join(changes) + ". " if changes
           else "The server outcome counts are identical. ")
    )
    for result in (control, fault):
        account = result["accounting"]
        explanation += (
            f"{result['name'].capitalize()}: {account['known_responses']:,} recorded responses, "
            f"{account['unknown_attempts']} attempts without a recorded response, and "
            f"{account['successful_calls_without_saved_result']} successful calls without "
            "a saved item result. "
        )
    return explanation + "Unknown attempts are not individually assumed billed; counters bound the total."


def report(results, pair, output):
    """Replace EVALUATION.md with the latest verdict and links to retained raw evidence."""
    lines = [
        "# Evaluation",
        "",
        f"**M2 verdict: {'PASS' if pair['passed'] else 'FAIL'}.**",
        "",
        "Required Compose profile only. No optional performance thresholds; the 300-second",
        "per-execution watchdog reports failure. Both executions reset the database and stub.",
        "",
        "## Configuration",
        "",
        "500 items for tenant-a (seed 42); 400 for tenant-b (seed 43).",
        "Four worker containers; fixed 150 ms; every seventh admitted request fails; capacity 2.",
        "Four-second renewable leases; heartbeat 1 s; idle poll 0.5 s; permit poll 0.1 s.",
        "Five total attempts, HTTP timeout 2 s, jittered backoff 0.25–2 s; uncertain permits cool down 1 s.",
        "",
        "## Measurements",
        "",
        "| Execution | Seconds | Items/s | Attempts | Retries | Billed | Recovery s |",
        "|---|---:|---:|---:|---:|---:|---:|",
    ]
    for r in results:
        if "seconds" in r and "stub_stats" in r:
            lines.append(
                f"| {r['name']} | {r['seconds']:.3f} | {r['items_per_second']:.3f} | "
                f"{r.get('attempt_count', '?')} | {r.get('retry_count', '?')} | "
                f"{r['stub_stats']['billed_calls']} | {r.get('recovery_seconds', '—')} |"
            )
    lines += ["", "## Paired billing", "", pair["explanation"], "", "## Assertions", ""]
    for r in results:
        lines += [f"### {r['name'].capitalize()}", ""]
        for run in r["runs"]:
            lines.append(f"- `{run['run_id']}` ({run['tenant']}): `{run.get('states', {})}`")
        lines.append("")
        if "stub_stats" in r:
            lines += [f"Stub counters: `{r['stub_stats']}`", ""]
        for check in r["checks"]:
            lines.append(
                f"- {'PASS' if check['passed'] else 'FAIL'} — **{check['name']}**: {check['reason']}"
            )
        lines.append("")
    for check in pair["checks"]:
        lines.append(
            f"- {'PASS' if check['passed'] else 'FAIL'} — **{check['name']}**: {check['reason']}"
        )
    lines += [
        "",
        "## Evidence and limits",
        "",
        f"Raw execution data and logs: `{output.relative_to(environment.ROOT)}/`.",
        "Each JSON contains item results, claims, attempts, progress snapshots, worker identities,",
        "timestamps, counters, and assertion reasons. Victim selection takes no row lock.",
        "The victim claim must remain unfinished, another worker must take over the same item,",
        "and that item must reach a terminal state. A selection/kill race fails these checks.",
        "Recovery is measured conservatively from dispatch to a different worker's",
        "recorded processing start; the killed container remains stopped without replacement.",
        "",
        "A NULL attempt HTTP status means unknown, not necessarily billed. Under the isolated",
        "profile, recorded responses are known billed calls; residual billing is bounded by",
        "unknown reservations. The server can bill a call whose response never reaches durable storage.",
        "",
        "This validates local SIGKILL behavior, not network partitions, paused-worker resumption,",
        "database failover, or production scale. Exactly-once billing is not claimed.",
        "Due retries wait behind fresh items within a tenant; takeover can be fast while a later retry",
        "waits about 85 seconds. Next improvement: prioritize due retries after abandoned work.",
        "",
        "Historical failures and superseded locked-kill results: [evaluation history](evaluation/README.md).",
        "Prior M1 evidence remains under evaluation/raw/m1-*. Redacted traces and gaps: [trace index](traces/README.md).",
    ]
    failed = [(r["name"], c) for r in results for c in r["checks"] if not c["passed"]]
    failed += [("pair", c) for c in pair["checks"] if not c["passed"]]
    if failed:
        lines += ["", "## Failed conditions", ""]
        for execution, check in failed:
            lines.append(
                f"- **Defect — {execution}/{check['name']}**: {check['reason']}. "
                "Next: inspect the corresponding raw records/logs, fix the failing behavior, "
                "and rerun the clean pair. This failure is not waived."
            )
    (environment.ROOT / "EVALUATION.md").write_text("\n".join(lines) + "\n")


async def run():
    """Run the control/fault pair sequentially and return its verdict and evidence path.

    Both executions share corpus bytes but reset database and stub state separately.
    Each invocation keeps a new evidence directory, including unsuccessful runs.
    """
    stamp = now().strftime("%Y%m%dT%H%M%SZ") + "-" + uuid4().hex[:6]
    output = environment.ROOT / "evaluation/raw" / stamp
    output.mkdir(parents=True)
    print(f"M2 evidence: {output.relative_to(environment.ROOT)}", flush=True)
    with tempfile.TemporaryDirectory(prefix="intake-m2-") as temporary:
        corpora = Path(temporary)
        for tenant, seed, size in PROFILE:
            generate(corpora / tenant, seed, size, tenant)
        results = [await execute(name, corpora, output) for name in ("control", "fault")]
    control, fault = results
    comparable = (
        "stub_stats" in control
        and "stub_stats" in fault
        and control.get("configuration") == fault.get("configuration")
        and all(all(v == 0 for v in r.get("empty_state", {"missing": 1}).values()) for r in results)
    )
    pair_checks = [
        {
            "name": "paired_control_configuration",
            "passed": comparable,
            "reason": "Same corpora/settings from fresh state; only fault execution injects SIGKILL",
        }
    ]
    # Attribute the billing delta to observed server outcomes, not assumed kill timing.
    if comparable:
        explanation = billing_summary(control, fault)
    else:
        explanation = (
            "The paired billed-call comparison is unavailable or invalid; see execution failures."
        )
    pair = {
        "checks": pair_checks,
        "explanation": explanation,
        "passed": all(c["passed"] for r in results for c in r["checks"])
        and all(c["passed"] for c in pair_checks),
    }
    save(output / "pair.json", pair)
    report(results, pair, output)
    for check in pair_checks:
        print(
            f"pair: {'PASS' if check['passed'] else 'FAIL'} {check['name']} — {check['reason']}",
            flush=True,
        )
    print(explanation, flush=True)
    return {"passed": pair["passed"], "evidence": str(output)}
