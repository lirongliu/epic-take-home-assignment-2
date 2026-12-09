# Evaluation

**M2 verdict: PASS.**

Required Compose profile only. No optional performance thresholds; the 300-second
per-execution watchdog reports failure. Both executions reset the database and stub.

## Configuration

500 items for tenant-a (seed 42); 400 for tenant-b (seed 43).
Four worker containers; fixed 150 ms; every seventh admitted request fails; capacity 2.
Four-second renewable leases; heartbeat 1 s; idle poll 0.5 s; permit poll 0.1 s.
Five total attempts, HTTP timeout 2 s, jittered backoff 0.25–2 s; uncertain permits cool down 1 s.

## Measurements

| Execution | Seconds | Items/s | Attempts | Retries | Billed | Recovery s |
|---|---:|---:|---:|---:|---:|---:|
| control | 98.053 | 9.179 | 1045 | 149 | 1045 | — |
| fault | 99.240 | 9.069 | 1046 | 150 | 1046 | 4.045239 |

## Paired billing

Control billed 1,045; fault billed 1,046; delta +1. The difference is +1 billed disconnects. Control: 1,045 recorded responses, 0 attempts without a recorded response, and 0 successful calls without a saved item result. Fault: 1,045 recorded responses, 1 attempts without a recorded response, and 0 successful calls without a saved item result. Unknown attempts are not individually assumed billed; counters bound the total.

## Assertions

### Control

- `5a7fa433-71eb-4fb2-861c-15ca7b1eee92` (tenant-a): `{'pending': 0, 'processing': 0, 'succeeded': 498, 'empty_content': 1, 'decode_failed': 1, 'failed': 0}`
- `1de079b8-252d-4f81-b4b6-dcf4f25d0112` (tenant-b): `{'pending': 0, 'processing': 0, 'succeeded': 398, 'empty_content': 1, 'decode_failed': 1, 'failed': 0}`

Stub counters: `{'billed_calls': 1045, 'admitted_calls': 1045, 'current_in_flight': 0, 'max_in_flight': 2, 'server_error_calls': 149, 'over_capacity_calls': 0, 'successful_calls': 896, 'disconnected_calls': 0}`

- PASS — **four_independent_workers**: Four distinct live worker containers, with automatic restart disabled
- PASS — **fresh_state**: Pipeline records and stub counters start at zero
- PASS — **required_profile**: 500 + 400 items, distinct seeds, 150 ms, failure every 7 admitted calls, capacity 2
- PASS — **second_submission_timing**: First run still had 500/500 nonterminal items after second submission
- PASS — **both_tenants_make_overlapping_progress**: Observed both runs with terminal and nonterminal items in the same snapshot
- PASS — **all_items_terminate**: 900 items captured; watchdog expired: False
- PASS — **per_item_contract_and_attribution**: Checked hashes, text, annotation, edges, distinct UUIDs, tenant/run attribution; 0 mismatches
- PASS — **tenant_negative_lookups**: Both item and run lookups reject the other tenant
- PASS — **shared_capacity**: Observed peak=2; capacity rejections=0
- PASS — **retry_policy**: Attempt cap, sequence and scheduled backoff; 0 violations
- PASS — **billing_reconciliation**: Billed=1045; known responses=1045; unknown attempts=0; saved successes=896
- PASS — **control_has_no_worker_loss**: All four workers stayed live in control samples

### Fault

- `b4fa1572-c84f-4281-96b6-bf1522d12d4b` (tenant-a): `{'pending': 0, 'processing': 0, 'succeeded': 498, 'empty_content': 1, 'decode_failed': 1, 'failed': 0}`
- `04c47314-3556-43dc-b9f4-fce59f487a2e` (tenant-b): `{'pending': 0, 'processing': 0, 'succeeded': 398, 'empty_content': 1, 'decode_failed': 1, 'failed': 0}`

Stub counters: `{'billed_calls': 1046, 'admitted_calls': 1046, 'current_in_flight': 0, 'max_in_flight': 2, 'server_error_calls': 149, 'over_capacity_calls': 0, 'successful_calls': 896, 'disconnected_calls': 1}`

- PASS — **four_independent_workers**: Four distinct live worker containers, with automatic restart disabled
- PASS — **fresh_state**: Pipeline records and stub counters start at zero
- PASS — **required_profile**: 500 + 400 items, distinct seeds, 150 ms, failure every 7 admitted calls, capacity 2
- PASS — **second_submission_timing**: First run still had 500/500 nonterminal items after second submission
- PASS — **both_tenants_make_overlapping_progress**: Observed both runs with terminal and nonterminal items in the same snapshot
- PASS — **all_items_terminate**: 900 items captured; watchdog expired: False
- PASS — **per_item_contract_and_attribution**: Checked hashes, text, annotation, edges, distinct UUIDs, tenant/run attribution; 0 mismatches
- PASS — **tenant_negative_lookups**: Both item and run lookups reject the other tenant
- PASS — **shared_capacity**: Observed peak=2; capacity rejections=0
- PASS — **retry_policy**: Attempt cap, sequence and scheduled backoff; 0 violations
- PASS — **billing_reconciliation**: Billed=1046; known responses=1045; unknown attempts=1; saved successes=896
- PASS — **victim_claim_unfinished**: Victim claim has no committed finish
- PASS — **recovered_item_terminal**: Different worker took over the selected item and it reached a terminal state: True
- PASS — **kill_during_overlap**: Both runs had unfinished items before and after the kill
- PASS — **worker_stays_dead_unreplaced**: Same four container identities; killed container exit 137; three live survivors in every post-kill sample
- PASS — **recovery_within_10_seconds**: Kill dispatch to processing start on a different worker: 4.045239 seconds

- PASS — **paired_control_configuration**: Same corpora/settings from fresh state; only fault execution injects SIGKILL

## Evidence and limits

Raw execution data and logs: `evaluation/raw/20261209T024848Z-c62008/`.
Each JSON contains item results, claims, attempts, progress snapshots, worker identities,
timestamps, counters, and assertion reasons. Victim selection takes no row lock.
The victim claim must remain unfinished, another worker must take over the same item,
and that item must reach a terminal state. A selection/kill race fails these checks.
Recovery is measured conservatively from dispatch to a different worker's
recorded processing start; the killed container remains stopped without replacement.

A NULL attempt HTTP status means unknown, not necessarily billed. Under the isolated
profile, recorded responses are known billed calls; residual billing is bounded by
unknown reservations. The server can bill a call whose response never reaches durable storage.

This validates local SIGKILL behavior, not network partitions, paused-worker resumption,
database failover, or production scale. Exactly-once billing is not claimed.
Due retries wait behind fresh items within a tenant; takeover can be fast while a later retry
waits about 85 seconds. Next improvement: prioritize due retries after abandoned work.

Historical failures and superseded locked-kill results: [evaluation history](evaluation/README.md).
Prior M1 evidence remains under evaluation/raw/m1-*. Redacted traces and gaps: [trace index](traces/README.md).
