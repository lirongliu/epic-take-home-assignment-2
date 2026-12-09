# Evaluation history

[EVALUATION.md](../EVALUATION.md) identifies the current acceptance run. Raw evidence
is retained, including failures; later passes do not change earlier verdicts.

| Evidence under `raw/` | Classification and explanation | Resolution / next action |
|---|---|---|
| `m2-regression-first.log` | **Defect:** the CLI called `.get()` on the list returned by `items`. The aborted test left work running; subsequent stub resets correctly returned 409, cascading into 13 reported failures. | CLI handling fixed; `m2-regression.log` records 27 passing tests. Test cleanup after an early abort still needs to drain outstanding work before resetting the shared stub. |
| `20261208T172420Z-aff2cd/` | **Defect:** the harness aborted both executions on transient Docker status-read connection failures. No valid paired result. | Read-only status checks now retry twice with logged warnings; persistent failures still fail. A later run reproduced and recovered from the disconnect. |
| `20261208T173016Z-06d4ea/` | **Defect:** Docker inspection and log capture failed in control; Compose startup failed in fault. Some raw logs could not be captured. The saved exceptions establish command failures, not a precise daemon root cause. | Keep as failed evidence. If repeated, inspect Docker health and stderr before rerunning; mutating commands are not automatically retried. |
| `20261208T171623Z-0ea615/`, `20261208T173135Z-00845f/`, `20261208T173541Z-214fac/` | **Defect in experiment design; superseded:** the harness held an item row lock during SIGKILL dispatch. This prevented result persistence and biased the failure timing, so these passes do not establish the final unlocked-kill scenario. | Removed the lock. Claim completion now commits with item state; acceptance requires an unfinished victim claim, takeover by another worker within ten seconds, and terminal completion. |
| `20261209T014313Z-1c7086/`, `20261209T015159Z-d8aeed/` | **Passing unlocked-kill runs:** each pair completed the mandatory checks; both recorded one additional billed disconnect. | Both are earlier unlocked runs. The former also retains the 38-test regression transcript. |

**Known limitation:** due retries wait behind fresh work within a tenant. An abandoned
item can resume within ten seconds, then wait about 85 seconds after a retryable
error. Next: prioritize eligible retries after abandoned claims, retaining tenant fairness.

A selection/kill race can finish the selected claim before SIGKILL arrives. This is
an **expected limitation of the unlocked experiment**, not proof of pipeline data loss;
the scenario must still fail its recovery assertion and preserve the evidence.

Network partitions, paused-worker resumption, and database failover are **scope cuts**;
the local SIGKILL results do not establish those guarantees.

## Evidence privacy

Personal home paths, machine/user names, and personal temporary-directory identifiers
in raw logs and JSON are replaced with explicit `[REDACTED: ...]` markers. Run IDs,
timestamps, counters, assertions, tracebacks, and failed approaches are retained.
These logs are evidence, not scripts to execute; use the repository README for commands.

## Fresh-environment verification

`raw/20261209T024848Z-c62008/` records a recreated virtual environment, dependency
installation/check, rebuilt Compose services, 38 passing tests, and a passing
control/fault pair. See `environment.json`, `regression-tests.log`, and the scenario
records. After preserving this evidence, the local stack was reset to an empty
database and four healthy workers at the user's request; the stopped-victim
assertion applies to the recorded fault execution, not this later reset.
