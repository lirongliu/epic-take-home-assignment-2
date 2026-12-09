"""Pure assertions over captured evidence; failed requirements stay failed."""

from collections import Counter, defaultdict

from intake_pipeline.storage.db import MAX_ATTEMPTS


def accounting(attempts, stats):
    """Bound billed calls using recorded responses and unresolved reservations.

    In this isolated stub profile, every recorded HTTP response is billed. An
    unresolved reservation may have died before sending, or lost a billed response:
    known responses <= billed calls <= known responses + unresolved reservations.
    """
    known = [a for a in attempts if a["http_status"] is not None]
    unknown = len(attempts) - len(known)
    observed = Counter(a["http_status"] for a in known)
    problems = []
    if not len(known) <= stats["billed_calls"] <= len(known) + unknown:
        problems.append("billed calls fall outside known responses plus unknown attempts")
    for key, count in [
        ("successful_calls", observed[200]),
        ("server_error_calls", sum(n for status, n in observed.items() if 500 <= status <= 599)),
        ("over_capacity_calls", observed[429]),
    ]:
        if stats[key] < count:
            problems.append(f"{key} is smaller than recorded HTTP responses")
    if stats["billed_calls"] != sum(
        stats[k]
        for k in (
            "successful_calls",
            "server_error_calls",
            "over_capacity_calls",
            "disconnected_calls",
        )
    ):
        problems.append("stub outcomes do not sum to billed calls")
    return {
        "known_responses": len(known),
        "unknown_attempts": unknown,
        "billed_without_recorded_response": stats["billed_calls"] - len(known),
        "unbilled_reservations": len(attempts) - stats["billed_calls"],
        "problems": problems,
    }


def retry_problems(items, attempts):
    """Find attempt-budget, sequencing, and scheduled-backoff violations per item."""
    by_item = defaultdict(list)
    for attempt in attempts:
        by_item[attempt["item_id"]].append(attempt)
    problems = []
    for item in items:
        history = sorted(by_item[item["item_id"]], key=lambda a: a["attempt"])
        if [a["attempt"] for a in history] != list(range(1, item["attempts"] + 1)):
            problems.append(f"{item['item_id']}: attempt count/sequence mismatch")
        if item["attempts"] > MAX_ATTEMPTS:
            problems.append(f"{item['item_id']}: attempt budget exceeded")
        for i, attempt in enumerate(history):
            delay = attempt["retry_delay"]
            # A crash can bypass retry scheduling; lease recovery still consumes the budget.
            if delay is None:
                continue
            status = attempt["http_status"]
            if status is not None and status != 429 and not 500 <= status <= 599:
                problems.append("retry scheduled for a permanent HTTP outcome")
            if not 0.25 <= delay <= min(2.0, 0.25 * 2 ** (attempt["attempt"] - 1)):
                problems.append("retry backoff outside documented range")
            if attempt["attempt"] >= MAX_ATTEMPTS:
                problems.append("retry scheduled after budget exhaustion")
            if i + 1 < len(history) and history[i + 1]["started_at"] < attempt["retry_at"]:
                problems.append("next attempt started before its scheduled retry time")
    return problems


def recovery_evidence(kill, claims, items):
    """Verify abandonment, takeover, and terminal completion without blocking the victim."""
    victim = next((c for c in claims if c["owner_token"] == kill["item"]["owner_token"]), None)
    abandoned = victim is not None and victim["finished_at"] is None
    recovered = [
        c for c in claims
        if c["tenant"] == kill["item"]["tenant"]
        and c["item_id"] == kill["item"]["item_id"]
        and c["owner_token"] != kill["item"]["owner_token"]
        and c["worker_id"] != kill["item"]["worker_id"]
        and c["claimed_at"] >= kill["at"]
        and c["processing_started_at"] is not None
        and c["processing_started_at"] >= kill["at"]
    ]
    seconds = min(
        ((c["processing_started_at"] - kill["at"]).total_seconds() for c in recovered),
        default=None,
    )
    terminal = any(
        row["tenant"] == kill["item"]["tenant"]
        and row["item_id"] == kill["item"]["item_id"]
        and row["state"] in ("succeeded", "empty_content", "decode_failed", "failed")
        for row in items
    )
    return abandoned, seconds, bool(recovered) and terminal


def evaluate(result, expected):
    """Check captured evidence against corpus expectations and mandatory requirements.

    Return named assertions and attach accounting, recovery time, and detailed
    violations to result so the saved JSON and report share the same findings.
    """
    checks = []

    def check(name, passed, reason):
        checks.append({"name": name, "passed": bool(passed), "reason": reason})

    initial = result["workers_initial"]
    check(
        "four_independent_workers",
        len(initial) == 4
        and all(w["running"] for w in initial)
        and len({w["container_id"] for w in initial}) == 4
        and all(w["restart_policy"] == "no" for w in initial),
        "Four distinct live worker containers, with automatic restart disabled",
    )
    check(
        "fresh_state",
        all(v == 0 for v in result["empty_state"].values())
        and all(v == 0 for v in result["stub_initial"].values()),
        "Pipeline records and stub counters start at zero",
    )
    check(
        "required_profile",
        result["configuration"]["stub"]["latency_mode"] == "fixed"
        and result["configuration"]["stub"]["latency_ms"] == 150
        and result["configuration"]["stub"]["failure_every_n"] == 7
        and result["configuration"]["stub"]["in_flight_capacity"] == 2
        and [(r["tenant"], r["size"]) for r in result["runs"]]
        == [("tenant-a", 500), ("tenant-b", 400)]
        and result["runs"][0]["seed"] != result["runs"][1]["seed"],
        "500 + 400 items, distinct seeds, 150 ms, failure every 7 admitted calls, capacity 2",
    )
    check(
        "second_submission_timing",
        result["submission_remaining_after"] >= 125,
        f"First run still had {result['submission_remaining_after']}/500 nonterminal items after second submission",
    )
    check(
        "both_tenants_make_overlapping_progress",
        result["overlap_observed"],
        "Observed both runs with terminal and nonterminal items in the same snapshot",
    )
    rows = result["items"]
    check(
        "all_items_terminate",
        len(rows) == 900
        and not result["timed_out"]
        and all(row["state"] not in ("pending", "processing") for row in rows),
        f"{len(rows)} items captured; watchdog expired: {result['timed_out']}",
    )
    item_errors = []
    seen = set()
    for row in rows:
        key = (row["tenant"], str(row["run_id"]), row["source_path"])
        want = expected.get(key)
        if want is None or key in seen:
            item_errors.append(f"Unexpected or duplicate item: {key}")
            continue
        seen.add(key)
        if any(
            row[field] != want[field] for field in ("sha256", "bytes", "corpus_id", "extension")
        ):
            item_errors.append(f"Metadata mismatch: {key}")
        edge = want["edge_case"]
        if edge:
            if (
                row["state"] != edge
                or row["attempts"] != 0
                or not row["error"]
                or row["annotation"] is not None
            ):
                item_errors.append(f"Edge-case contract failed: {key}")
        elif (
            row["state"] != "succeeded"
            or not row["annotation"]
            or row["annotation"].get("sha256") != want["sha256"]
            or row["extracted_text"] != want["extracted_text"]
        ):
            item_errors.append(f"Processing result mismatch: {key}")
    check(
        "per_item_contract_and_attribution",
        not item_errors and len(seen) == len(expected) and len({r["item_id"] for r in rows}) == 900,
        f"Checked hashes, text, annotation, edges, distinct UUIDs, tenant/run attribution; {len(item_errors)} mismatches",
    )
    check(
        "tenant_negative_lookups",
        len(result["negative_lookups"]) == 4 and all(result["negative_lookups"]),
        "Both item and run lookups reject the other tenant",
    )
    stats = result["stub_stats"]
    check(
        "shared_capacity",
        stats["max_in_flight"] <= 2 and stats["over_capacity_calls"] == 0,
        f"Observed peak={stats['max_in_flight']}; capacity rejections={stats['over_capacity_calls']}",
    )
    retry_errors = retry_problems(rows, result["attempts"])
    check(
        "retry_policy",
        not retry_errors,
        f"Attempt cap, sequence and scheduled backoff; {len(retry_errors)} violations",
    )
    result["accounting"] = accounting(result["attempts"], stats)
    saved = sum(row["state"] == "succeeded" for row in rows)
    check(
        "billing_reconciliation",
        not result["accounting"]["problems"]
        and stats["successful_calls"] >= saved
        and stats["current_in_flight"] == 0,
        f"Billed={stats['billed_calls']}; known responses={result['accounting']['known_responses']}; "
        f"unknown attempts={result['accounting']['unknown_attempts']}; saved successes={saved}",
    )
    result["accounting"]["successful_calls_without_saved_result"] = (
        stats["successful_calls"] - saved
    )
    if result["name"] == "fault":
        kill = result["kill"]
        abandoned, seconds, completed = (
            recovery_evidence(kill, result["claims"], rows) if kill else (False, None, False)
        )
        check(
            "victim_claim_unfinished",
            abandoned,
            "Victim claim has no committed finish"
            if abandoned else "No unfinished victim claim: selection/kill race or missing evidence",
        )
        check(
            "recovered_item_terminal",
            completed,
            f"Different worker took over the selected item and it reached a terminal state: {completed}",
        )
        check(
            "kill_during_overlap",
            kill is not None and kill["both_active_before"] and kill["both_active_after"],
            "Both runs had unfinished items before and after the kill",
        )
        samples = result["worker_samples"]
        if kill:
            target = kill["worker"]["container_id"]
            initial_ids = {w["container_id"] for w in initial}
            after = [s for s in samples if s["at"] >= kill["confirmed_at"]]
            dead = bool(after) and all(
                {w["container_id"] for w in sample["workers"]} == initial_ids
                and sum(w["running"] for w in sample["workers"]) == 3
                and all(
                    not w["running"] and w["exit_code"] == 137 and w["restart_count"] == 0
                    for w in sample["workers"]
                    if w["container_id"] == target
                )
                for sample in after
            )
        else:
            dead = False
        result["recovery_seconds"] = seconds
        check(
            "worker_stays_dead_unreplaced",
            dead,
            "Same four container identities; killed container exit 137; three live survivors in every post-kill sample",
        )
        check(
            "recovery_within_10_seconds",
            abandoned and seconds is not None and 0 <= seconds <= 10,
            f"Kill dispatch to processing start on a different worker: {seconds} seconds",
        )
    else:
        check(
            "control_has_no_worker_loss",
            all(
                len(s["workers"]) == 4 and all(w["running"] for w in s["workers"])
                for s in result["worker_samples"]
            ),
            "All four workers stayed live in control samples",
        )
    result["violations"] = {
        "items": item_errors,
        "retries": retry_errors,
        "accounting": result["accounting"]["problems"],
    }
    return checks
