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
| control | 96.755 | 9.302 | 1045 | 149 | 1045 | — |
| fault | 97.799 | 9.203 | 1046 | 150 | 1046 | 3.691653 |

## Paired billing

Control billed 1045; fault billed 1046; delta +1. The delta decomposes into these server outcomes: {'successful_calls': 1, 'server_error_calls': 0, 'over_capacity_calls': 0, 'disconnected_calls': 0}. Control accounting: {'known_responses': 1045, 'unknown_attempts': 0, 'billed_without_recorded_response': 0, 'unbilled_reservations': 0, 'problems': [], 'successful_calls_without_saved_result': 0}. Fault accounting: {'known_responses': 1046, 'unknown_attempts': 0, 'billed_without_recorded_response': 0, 'unbilled_reservations': 0, 'problems': [], 'successful_calls_without_saved_result': 1}. Successful calls without a saved result represent repeated/lost successful work; disconnected calls remain billed. Reservations without a recorded HTTP response remain individually uncertain, even when aggregate counters reveal how many were billed.

## Assertions

### Control

- `8f883898-2c88-4049-bffb-0a2afee5ff18` (tenant-a): `{'pending': 0, 'processing': 0, 'succeeded': 498, 'empty_content': 1, 'decode_failed': 1, 'failed': 0}`
- `db88087d-1d17-4aab-bc83-4e2ccf989f59` (tenant-b): `{'pending': 0, 'processing': 0, 'succeeded': 398, 'empty_content': 1, 'decode_failed': 1, 'failed': 0}`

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

- `d17d4d7f-f83d-445b-95bb-3708dc536db6` (tenant-a): `{'pending': 0, 'processing': 0, 'succeeded': 498, 'empty_content': 1, 'decode_failed': 1, 'failed': 0}`
- `1544f568-fea2-4b15-a9ca-6ee3d73ca049` (tenant-b): `{'pending': 0, 'processing': 0, 'succeeded': 398, 'empty_content': 1, 'decode_failed': 1, 'failed': 0}`

Stub counters: `{'billed_calls': 1046, 'admitted_calls': 1046, 'current_in_flight': 0, 'max_in_flight': 2, 'server_error_calls': 149, 'over_capacity_calls': 0, 'successful_calls': 897, 'disconnected_calls': 0}`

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
- PASS — **billing_reconciliation**: Billed=1046; known responses=1046; unknown attempts=0; saved successes=896
- PASS — **kill_owned_nonterminal_item**: Target row was locked and verified processing while SIGKILL was dispatched
- PASS — **kill_during_overlap**: Both runs had unfinished items before and after the kill
- PASS — **worker_stays_dead_unreplaced**: Same four container identities; killed container exit 137; three live survivors in every post-kill sample
- PASS — **recovery_within_10_seconds**: Kill dispatch to processing start on a different worker: 3.691653 seconds

- PASS — **paired_control_configuration**: Same corpora/settings from fresh state; only fault execution injects SIGKILL

## Evidence and limits

Raw execution data and logs: `evaluation/raw/20261208T173541Z-214fac/`.
Each JSON contains item results, claims, attempts, progress snapshots, worker identities,
timestamps, counters, and assertion reasons. The killed row is locked while SIGKILL is
dispatched. Recovery is measured conservatively from dispatch to a different worker's
recorded processing start; the killed container remains stopped without replacement.

A NULL attempt HTTP status means unknown, not necessarily billed. Under the isolated
profile, recorded responses are known billed calls; residual billing is bounded by
unknown reservations. The server can bill a call whose response never reaches durable storage.

This validates local SIGKILL behavior, not network partitions, paused-worker resumption,
database failover, or production scale. Exactly-once billing is not claimed.
Prior M1 evidence remains under evaluation/raw/m1-*. Agent traces still need privacy review/export.
