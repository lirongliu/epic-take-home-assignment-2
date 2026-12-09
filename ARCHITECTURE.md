# Architecture

M1 and the M2 runner are implemented. The CLI is the submission/query service; no extra HTTP server,
message broker, or ORM is needed. Compose runs PostgreSQL, one stub, and configurable
worker replicas (default four). M2 runs a clean control and fault pair and records mandatory assertions.

```mermaid
flowchart LR
    Generator[Corpus generator] --> Corpus[Manifest and files]
    Corpus --> CLI[./intake submit]
    CLI -->|Validate and snapshot bytes in one transaction| DB[(PostgreSQL)]
    DB -->|Tenant-fair durable claims| Workers[Worker processes]
    Workers --> Extract[Declared-type extraction]
    Extract -->|Empty or invalid: terminal result| DB
    Extract --> Permits[Two leased PostgreSQL permits]
    Permits -->|HTTP raw bytes only| Stub[aiohttp annotation stub]
    Stub -->|Annotation or failure| Workers
    Workers -->|Fenced result or scheduled retry| DB
    Queries[./intake status / item / items] --> DB
```

## Small module boundaries

- `service/api.py`: snapshot a corpus and query tenant-scoped results.
- `storage/schema.sql`: tenants, runs, items, two annotation-slot rows, claims, and attempts.
- `storage/db.py`: SQL claims, renewal, annotation permits, and result writes.
- `processing/extract.py`: declared-type validation and text extraction.
- `workers/worker.py`: one asyncio worker loop, heartbeat, HTTP calls, and retry policy.
- `service/environment.py`: thin Compose lifecycle wrapper.
- `src/environment/`: Compose and Docker build definitions.
- `corpus/` and `stub/`: independent generator and HTTP dependency simulator.

## Durable ownership and handoffs

Submission trusts the CLI tenant, rejects a mismatched manifest, and snapshots the
bytes atomically. Each item has a UUID; content has SHA-256. Every submission is a
new run; duplicates remain separate items and make separate annotation calls.

Workers lock a ready tenant row with `FOR UPDATE SKIP LOCKED`, choose its eligible
item, and update its ownership token and four-second lease in one transaction.
Tenants with abandoned work get priority; otherwise least-recently-served tenants
get preference. Within a tenant, expired claims are chosen before ordinary pending work. Transactions end before HTTP calls;
no database lock is held while waiting for the stub.

The heartbeat runs every second and extends the item and any held permit. Only
unexpired matching ownership can renew or save results. If renewal fails, processing
is cancelled. An expired processing item can be reclaimed with a new token. Polling
is every 0.5 seconds. Stale-token and expired-lease writes are rejected by SQL.
The M2 harness measures recovery from kill dispatch to processing start by a
different worker, using a timestamp in the claim audit record.

Two leased permit rows coordinate the four workers. Reserving a slot and incrementing
an item's attempt counter happens in one transaction before HTTP. The request has
a two-second timeout; responses are consumed before release. An uncertain response
gets a one-second permit cooldown for remote disconnect cleanup. A dead worker's
permit expires after at most four seconds from its last renewal.

No finite timeout proves safety under arbitrary process pauses or network partitions.
In particular, a paused process resuming after permit expiry needs further evaluation;
the local design does not claim distributed exactly-once effects or universal capacity
safety. M2 exercises the specified worker-kill case, not all failure modes.

## States and retry semantics

`pending -> processing -> succeeded | empty_content | decode_failed | failed`.
Transient errors return to `pending` with `next_attempt_at`; no separate retry state.
An abandoned `processing` item is directly reclaimed with new ownership.

TXT is UTF-8, JSON and CSV are parsed using the declared extension, and their original
text is retained. Empty files and decode errors terminate before annotation. PNGs
carry no extracted text. Unsupported extensions fail with a machine-readable reason.

Annotation attempts are capped at five. Retry connection errors, timeouts, 429, and
5xx using jittered exponential backoff (0.25 seconds to 2 seconds). Other HTTP errors
and malformed/hash-mismatched annotations fail immediately. Every unsuccessful
terminal item has an error code and message. Success clears any prior retry error.

The attempt counter is a durable reservation count. A crash before sending can leave
an unbilled attempt; a crash after billing but before saving can cause duplicate billing.
Results are committed per item, making them queryable while a run is still active.

## Isolation and local fidelity

Content queries and item writes include tenant context; the schema uses a composite
(tenant, run_id) foreign key. Shared queue scheduling inspects tenant IDs and readiness,
not cross-tenant content. Status is the specified progress-only command without a
tenant argument. Authentication is intentionally outside scope.

PostgreSQL and HTTP are real, and workers are separate processes. Annotation answers
and dependency failures are simulated. Production-sized blobs, indexing, migrations,
cloud failures, and horizontal database scaling are not evaluated here. Local inputs
fit comfortably in PostgreSQL; object storage would be preferable for large documents.

## Stub lifecycle

The stub uses aiohttp with handler cancellation enabled. Each admitted handler sleeps
for its configured latency and sends its response before releasing capacity in
`finally`. Disconnects cancel the handler and remain billed. Reset rejects active
requests. Pipeline workers access the stub only over HTTP, never by importing it.

## M2 evidence

`evaluation/scenario.py` orchestrates the required 500/400-item pair. Each execution
recreates the database volume and resets stub counters/sequences. Both have four
worker processes, fixed 150 ms latency, every seventh admitted request failing, and
capacity two. The fault execution alone kills a worker after both tenants show
progress while both are unfinished. Victim selection does not lock or pause the worker.
Afterward, an unfinished victim claim, a different worker's takeover, and terminal
item state must be present in the database. A selection/kill race fails the assertions.

`work_claims` records ownership, actual processing start, and claim completion.
Claim completion commits atomically with the item transition, including scheduled retries. `annotation_attempts`
records reservations, observed HTTP status, and committed retry timing. NULL status
means unknown; it does not prove a request was sent. `evaluation/checks.py` checks
captured evidence and leaves every failed requirement failed. Post-kill Docker
snapshots verify container identity, exit code 137, three surviving workers, and no
restart. Results and logs are saved before the next clean execution overwrites DB state.

No optional performance targets are imposed. A 300-second watchdog prevents an
unbounded hang and marks the execution failed. Every mandatory check and reason is
printed; the command exits zero only when both executions and paired checks pass.
