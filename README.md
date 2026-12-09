# Content Intake Pipeline

Python implementation of the Epiq content intake take-home assignment.

## Status

The M1 pipeline is implemented and tested: corpus generation, the annotation stub,
PostgreSQL-backed processing, incremental queries, tenant isolation, and Compose
lifecycle commands. M2 adds an owned-worker SIGKILL, a paired clean-state control,
and evidence-backed assertions. See EVALUATION.md for the latest measured verdict.

## Prerequisites and setup

- Python 3.11 or newer.
- Docker with Compose, running. The CLI also finds Docker Desktop at its usual macOS path.
- Free host ports 55432 for PostgreSQL and 8080 for the stub.

```sh
python3 -m venv .venv          # python3 must be 3.11+
source .venv/bin/activate
python -m pip install -e '.[dev]'
./intake setup                # download/build images; network allowed during setup
./intake up --workers 4       # uses local images; no downloads or build
```

Run `setup` again after changing application source or dependencies. `up` is
idempotent and preserves data; `down` removes this Compose project's containers
AND database volume. `reset --workers 4` is `down` followed by `up`, giving a clean
slate. Both `up` and `reset` default to four workers.

If port 8080 is occupied, choose another host port:

```sh
STUB_PORT=18080 ./intake up --workers 4
```

Use the same `STUB_PORT` for subsequent lifecycle commands. It changes only the
published host port; workers still call `http://stub:8080` inside Compose. Set
`STUB_URL=http://127.0.0.1:18080` for host-side tests. The default remains 8080.
No external service is contacted during processing. Runtime dependencies are
`aiohttp` and `psycopg`; the dev extra supplies tooling.

## Layout

- `intake`: executable CLI entrypoint.
- `src/intake_pipeline/`: CLI, corpus generator, stub, storage, processing,
  workers, submission/query functions, and the M2 evaluation runner.
- `src/environment/`: local environment definitions and lifecycle support.
- `tests/`: HTTP-only stub conformance suite and focused pipeline tests.
- `evaluation/raw/`: M1 evidence and timestamped M2 control/fault records and logs.
- `traces/`: redacted agent session exports, coverage, and documented gaps.
- `DECISIONS.md`, `ARCHITECTURE.md`, `EVALUATION.md`: design and evidence.

## Corpus generation

No third-party dependencies are needed for this command.

```sh
./intake corpus --seed 42 --size 50 --tenant tenant-a --out .local/corpus-a
./intake corpus --out .local/corpus-a --verify
```

Use `--force` when generating to replace a non-empty output directory. This deletes
its previous contents. The working directory and its ancestors cannot be used as
output directories. Verification is read-only, takes arguments from the manifest,
prints JSON listing missing/extra/changed files, and exits non-zero on a mismatch.
Do not combine `--verify` with generation arguments or `--force`.

Each corpus has exactly `size` files, including `size // 10` duplicates and two
edge cases. Original files rotate through TXT, JSON, CSV, and valid 8x8 RGB PNGs.
Duplicates have distinct paths and retain their source extension. The empty TXT
and PNG-disguised-as-JSON are the only items with `expects_annotation: false`.

The manifest uses `arguments` for seed/size/tenant, `files` for ordered item entries,
and `edge_cases` to map outcome names to paths relative to `files/`. Entry order is
zero-based; `duplicate_of` is the original relative path. Ordinary items have
`expected_outcome: "success"`; the pipeline uses `succeeded` for that outcome.

Canonical JSON means sorted keys, compact separators, ASCII-escaped strings, and
UTF-8 bytes. `digest` is SHA-256 of the canonical manifest with the `digest` field
omitted. The saved manifest adds one trailing newline. `corpus_id` is SHA-256 of
canonical arguments. File bytes depend only on seed and size, never tenant or path.
PNGs use uncompressed DEFLATE to avoid compression-version-dependent output.

Run the generator checks without installing test dependencies:

```sh
PYTHONPATH=src python3 -m unittest discover -s tests -p test_corpus.py -v
```

Checks include all supported sizes, hashes and duplicate counts, valid file formats,
repeatability, tenant-independent bytes, overwrite behavior, tamper detection,
and a CLI round trip. Generator checks use seed 42 across sizes 50–500 for tenant-a;
repeatability also uses seeds -123/124, sizes 400/500, and tenants tenant-a/tenant-b;
format checks use seed 7, size 50, tenant-a. These are tests, not pipeline runs.

## Annotation stub

For a standalone stub (without Compose), activate the virtual environment and run:

```sh
source .venv/bin/activate
./intake stub                  # foreground, localhost:8080
# Or: ./intake stub --port 18080
```

The stub is one aiohttp process with one asyncio event loop. Stop it with Ctrl+C.
Use the virtual environment created in the setup steps for all CLI commands.

```sh
curl -s http://localhost:8080/healthz
curl -s http://localhost:8080/v1/annotate \
  -H 'Content-Type: application/json' -d '{"content_b64":"aGVsbG8="}'
curl -s http://localhost:8080/v1/stats
curl -s http://localhost:8080/v1/reset \
  -H 'Content-Type: application/json' -d '{"failure_every_n":0}'
```

The annotation contains the raw content's SHA-256 and byte count. A separate `meta`
object reports the configured delay for that call. No external services are used.

| Configuration field | Default |
|---|---|
| `latency_mode` | `fixed` (`jitter` is also supported) |
| `latency_ms` | 150 |
| `latency_jitter_min_ms` / `latency_jitter_max_ms` | 50 / 250 |
| `latency_seed` | 20260803 |
| `failure_every_n` | 7 (0 disables failures) |
| `failure_status` | 500 (any 5xx) |
| `in_flight_capacity` | 2 |

Set startup values through upper-case `STUB_` environment variables, for example
`STUB_LATENCY_MS=300 ./intake stub`. Delays are non-negative integer milliseconds.
Reset accepts a flat partial patch; omitted settings retain their values. Empty
reset bodies are allowed. Invalid patches return 400 without changing state;
reset while requests are in flight returns 409 without changing state.

Every valid annotation request is billed before capacity checking. Invalid requests
return 400 without billing; excess requests return billed 429s without waiting.
Only admitted requests advance the failure and jitter sequences. Scheduled failures
hold their slot for the full latency, just like successes. Disconnected callers
release their slot early but remain billed. No Retry-After header is sent.

Stats include the required counters plus `admitted_calls`, `successful_calls`, and
`disconnected_calls`. Success/server-error counters record responses sent by the
server, not proof that the client received them. At idle, billed calls reconcile as
successes + server errors + capacity rejections + disconnected calls.

In a second terminal, with the stub running, run the HTTP conformance suite:

```sh
source .venv/bin/activate
python -m unittest discover -s tests -p 'test_stub_conformance.py' -v
# Custom port:
STUB_URL=http://127.0.0.1:18080 PYTHONPATH=src python -m unittest discover -s tests -v
```

The suite uses `unittest.IsolatedAsyncioTestCase` and `aiohttp.ClientSession`,
communicates only over HTTP, and resets the stub between cases. Run it
against a dedicated instance without other clients; do not parallelize these tests.
Tests deliberately fail if the stub is unavailable. The full suite also runs the
independent corpus tests.

## M1 pipeline walkthrough

```sh
./intake corpus --seed 42 --size 50 --tenant tenant-a --out .local/m1-a
./intake submit --corpus .local/m1-a --tenant tenant-a
# Copy run_id from the JSON response:
./intake status --run RUN_ID
./intake items --tenant tenant-a --run RUN_ID --state succeeded
./intake item --tenant tenant-a --id ITEM_ID
```

Submission checks manifest integrity, file hashes, and tenant context, then copies
all bytes into PostgreSQL in one transaction. Each submission creates a new run and
new UUIDs for every item. SHA-256 identifies content; duplicates are not cached or
collapsed. You may remove the source corpus after submission without affecting work.

Run `status` repeatedly to see concurrent processing and query results while other
items are unfinished. Under the default stub, a 50-file run should end with 48
`succeeded`, one `empty_content`, and one `decode_failed`. The two edge cases must
have zero annotation attempts. Unexpected failures remain visible as `failed`.

`item` and `items` require the correct tenant and return not found for the wrong
one. `status` has no tenant flag in the required interface and exposes progress,
not extracted content or annotations. CLI errors go to stderr and exit non-zero;
successful queries write JSON to stdout.

| State | Meaning |
|---|---|
| `pending` | Eligible now or waiting for `next_attempt_at` |
| `processing` | Worker owns a renewable lease |
| `succeeded` | Extracted result and annotation durably saved |
| `empty_content` | Empty bytes; terminal, no HTTP request |
| `decode_failed` | Declared text format cannot be parsed; terminal, no HTTP request |
| `failed` | Permanent error or exhausted annotation attempts |

The policy is five total annotation attempts, two-second HTTP timeout, exponential
backoff with jitter from 0.25 seconds up to 2 seconds, retrying connection failures,
timeouts, 429, and 5xx. Other HTTP errors and invalid annotations fail immediately.
Leases last four seconds, renew every second, and abandoned-work polling is every
0.5 seconds. Two PostgreSQL permits bound annotation calls across all workers.
Expired claims are prioritized before ordinary pending work, across and within tenants.
Attempts count reservations made before HTTP, not guaranteed billed requests. Claim
and attempt audit tables retain recovery timestamps, HTTP observations, and retry timing.

## M1 tests

With a dedicated, idle Compose stack running (tests reset the shared stub):

```sh
INTAKE_INTEGRATION=1 PYTHONPATH=src python -m unittest discover -s tests -v
# If using host port 18080:
INTAKE_INTEGRATION=1 STUB_URL=http://127.0.0.1:18080 PYTHONPATH=src \
  python -m unittest discover -s tests -v
```

The integration flag enables pipeline and lease tests; without it those tests are
explicitly skipped. The HTTP conformance suite still requires a running stub.
Tests cover extraction, incremental queries, concurrent workers, tenant isolation,
repeated content, durable input snapshots, retries, and stale ownership rejection.
Use Compose `restart` (not `down` or `reset`) to check persistence across restarts:

```sh
docker compose -f src/environment/compose.yaml restart postgres stub worker
./intake up --workers 4
./intake items --tenant tenant-a --run RUN_ID
```

## Reported M1 runs

All reported runs used 50 items. Exact run IDs, timestamps, totals, and configuration
are in `evaluation/raw/m1-results.json`; the test transcript is `evaluation/raw/m1-tests.log`.

| Seed | Tenant | Executions |
|---|---|---|
| 42 | `m1-0a3936f814624269ac72694e28ed94f3` | 2 |
| 42 | `m1-0a3936f814624269ac72694e28ed94f3-other` | 1 |
| 43 | `m1-d42731c7f2d1424881083cb01e71f955` | 1 |

Seed 42 runs use default stub behavior; seed 43 is the deliberate retry-exhaustion
case (latency 0, every admitted call fails). Test corpus directories are temporary.

## M2 scenario

Rebuild images after updating source. The audit tables are initialized on a fresh
database; `scenario` recreates it automatically. For standalone tests after a schema
change, use `reset` once after setup.

```sh
source .venv/bin/activate
./intake setup
STUB_PORT=18080 ./intake scenario
```

Omit `STUB_PORT` to use the required default host port 8080. The scenario deliberately
clears the Compose database before each execution. Do not run it alongside manual
submissions or the conformance suite. It generates temporary corpora with fixed inputs:

| Execution | Tenant | Seed | Items |
|---|---|---:|---:|
| Control and fault | `tenant-a` | 42 | 500 |
| Control and fault | `tenant-b` | 43 | 400 |

Both executions start with four workers, fixed 150 ms latency, failure every seventh
admitted request, and capacity two. Only the fault execution sends SIGKILL. The second
corpus is submitted while at least 25% of the first is unfinished. The fault waits
for overlapping progress, selects an active item without locking it, and sends SIGKILL.
The database must show that the victim claim never finished, a different worker
started processing that item within ten seconds, and the item eventually became terminal.
If the victim finishes before the kill, the scenario fails rather than killing another
worker. The worker remains stopped and unreplaced.

Each mandatory assertion prints PASS/FAIL and a reason. Exit status is zero only
when both executions and the paired checks pass. A 300-second per-execution watchdog
fails hung executions; there are no optional throughput or billing-delta thresholds.
`EVALUATION.md` is refreshed with the verdict, metrics, assertions, and billing
explanation. Each unique directory in `evaluation/raw/` retains `control.json`,
`fault.json`, `control.log`, `fault.log`, and `pair.json`, including unsuccessful runs.
The fault database and its three surviving workers remain available for inspection.
Docker status reads retry a daemon connection failure twice (after 0.25 and 0.5
seconds), logging each retry to stderr. Persistent failures still fail the scenario;
mutating commands, including SIGKILL, are never automatically retried.

For manual fault injection:

```sh
./intake kill-worker --index 2
```

Indices are one-based Compose replica numbers. Omitting the index selects the first
live worker. The command prints its container/worker identity and uses SIGKILL on
exactly one live worker. `up` will explicitly restart stopped workers; the scenario
never calls it after the kill.

The ordinary unittest suite also tests the evaluator's rejection of invalid billing
and retry evidence. It does not implicitly run the full M2 pair. Run `scenario`
separately for the required 900-item control and 900-item fault executions.

## Unmet requirements and limitations

Historical failures, fixes, and superseded measurements are summarized in
[evaluation/README.md](evaluation/README.md); failed evidence is retained.

Due retries currently wait behind fresh items within a tenant. Abandoned work has
priority, but a later retry can wait about 85 seconds in the required profile.
This is a known latency limitation; the next improvement is to prioritize eligible
retries after abandoned work while preserving fairness between tenants.

Agent trace coverage and unavailable sessions are documented in [traces/README.md](traces/README.md).
No additional
kill-phase matrix, network-partition test, or production-scale evaluation is claimed.

This is a small local implementation: input bytes reside in PostgreSQL, each DB
operation opens a short connection, and there is no API server, broker, cache,
connection pool, production migration framework, or real OCR. JSON/CSV are validated
and their original UTF-8 text is preserved; PNG has no extracted text.

A billed request can be repeated after a crash before its result is saved. NULL HTTP
status in the attempt log means unknown. Aggregate isolated stub counters can bound
how many unknown reservations were billed, but cannot identify individual calls.
Exactly-once billing is not claimed. Paused-worker resumption and network partitions
remain unproven at the external HTTP boundary, even though stale database writes are fenced.
