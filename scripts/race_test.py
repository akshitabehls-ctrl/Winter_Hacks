#!/usr/bin/env python3
"""Concurrent claim race proof script against a live Blanket Run HTTP API.

Modes:
    --mode same-bundle (default):
        Pick one AVAILABLE bundle and fire N concurrent claims as different volunteers.
        Expects exactly 1 winner (200) and N-1 expected losers (409). Any non-409 loser
        (5xx, 503, timeouts, network errors, non-409 4xx) fails with response body.

    --mode spread:
        Pick up to N AVAILABLE bundles at the SAME collection point (hub) and fire one
        concurrent claim per bundle as different volunteers. Expects EVERY claim to
        succeed (200). Any 409 is reported as FALSE_CONFLICT (with bundleId and body),
        any other non-200 is reported as a failure, and the script exits non-zero.

Usage:
    python scripts/race_test.py https://<api-id>.execute-api.<region>.amazonaws.com/prod
    python scripts/race_test.py https://<api-id>.execute-api.<region>.amazonaws.com/prod --mode spread -n 5
    python scripts/race_test.py https://<api-id>.execute-api.<region>.amazonaws.com/prod -n 15 --reset --admin-key "$ADMIN_KEY"
    BLANKET_RUN_API_URL=https://... python scripts/race_test.py

Uses only the Python standard library (no external dependencies required).
"""

from __future__ import annotations

import argparse
import json
import os
import socket
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from typing import Any


def _http_json(
    method: str,
    url: str,
    payload: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    timeout: float = 15.0,
) -> tuple[int, dict[str, Any], str | None]:
    """Perform an HTTP JSON request, returning (status_code, body_dict, transport_error_kind).

    status_code == 0 indicates a client/transport failure (TIMEOUT, NETWORK_ERROR, CLIENT_ERROR).
    """
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req_headers: dict[str, str] = {}
    if data is not None:
        req_headers["Content-Type"] = "application/json"
    if headers:
        req_headers.update(headers)
    req = urllib.request.Request(url, data=data, headers=req_headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, (json.loads(raw) if raw else {}), None
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            parsed = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            parsed = {"raw": raw}
        return exc.code, parsed, None
    except (TimeoutError, socket.timeout) as exc:
        return 0, {"error": f"Request timed out after {timeout}s ({exc})"}, "TIMEOUT"
    except urllib.error.URLError as exc:
        reason = exc.reason
        if isinstance(reason, (TimeoutError, socket.timeout)) or "timed out" in str(reason).lower():
            return 0, {"error": f"Request timed out: {reason}"}, "TIMEOUT"
        return 0, {"error": f"Network error: {reason}"}, "NETWORK_ERROR"
    except Exception as exc:  # pragma: no cover - safety net
        return 0, {"error": f"Client error: {exc}"}, "CLIENT_ERROR"


def _classify_same_bundle_result(status: int, transport_error: str | None) -> str:
    if status == 200:
        return "WINNER"
    if status == 409:
        return "EXPECTED_LOSER_409"
    if transport_error == "TIMEOUT":
        return "TIMEOUT"
    if transport_error is not None:
        return transport_error
    if 500 <= status <= 599:
        return "SERVER_5XX"
    return f"UNEXPECTED_HTTP_{status}"


def _classify_spread_result(status: int, transport_error: str | None) -> str:
    if status == 200:
        return "SUCCESS"
    if status == 409:
        return "FALSE_CONFLICT"
    if transport_error == "TIMEOUT":
        return "TIMEOUT"
    if transport_error is not None:
        return transport_error
    if status == 503:
        return "BUSY_503"
    if 500 <= status <= 599:
        return "SERVER_5XX"
    return f"UNEXPECTED_HTTP_{status}"


def _point_totals(state: dict[str, Any]) -> dict[str, tuple[int, int]]:
    totals: dict[str, tuple[int, int]] = {}
    for p in state.get("collectionPoints", []):
        b = (
            int(p["availableBlankets"])
            + int(p["reservedBlankets"])
            + int(p.get("inTransitBlankets", 0))
            + int(p.get("deliveredBlankets", 0))
        )
        j = (
            int(p["availableJackets"])
            + int(p["reservedJackets"])
            + int(p.get("inTransitJackets", 0))
            + int(p.get("deliveredJackets", 0))
        )
        totals[p["pointId"]] = (b, j)
    return totals


def _maybe_reset_and_fetch_state(
    base: str,
    timeout: float,
    reset: bool,
    admin_key: str | None,
) -> tuple[dict[str, Any] | None, int]:
    if reset:
        if not admin_key:
            print(
                "ERROR: --reset requires --admin-key (or BLANKET_RUN_ADMIN_KEY env var) for X-Admin-Key.",
                file=sys.stderr,
            )
            return None, 1
        reset_status, reset_body, reset_err = _http_json(
            "POST",
            f"{base}/demo/reset",
            headers={"X-Admin-Key": admin_key},
            timeout=timeout,
        )
        if reset_status != 200:
            print(
                f"ERROR: POST /demo/reset failed (status={reset_status}, err={reset_err}): {reset_body}",
                file=sys.stderr,
            )
            return None, 1
        print("[race_test] Demo state reset via POST /demo/reset (200 OK).")

    status, before_state, err = _http_json("GET", f"{base}/state", timeout=timeout)
    if status != 200:
        print(f"ERROR: GET /state returned status={status} (err={err}): {before_state}", file=sys.stderr)
        return None, 1

    if not before_state.get("shelters"):
        print(
            "ERROR: No shelters found in /state. Run POST /demo/reset with X-Admin-Key (or pass --reset --admin-key).",
            file=sys.stderr,
        )
        return None, 1
    return before_state, 0


def _verify_common_invariants(
    before_state: dict[str, Any],
    after_state: dict[str, Any],
    chosen_point_id: str,
    chosen_shelter_id: str,
    expected_delta_b: int,
    expected_delta_j: int,
) -> list[str]:
    failures: list[str] = []
    before_totals = _point_totals(before_state)
    after_totals = _point_totals(after_state)

    for pid, before_pair in before_totals.items():
        after_pair = after_totals.get(pid)
        if after_pair != before_pair:
            failures.append(f"Conservation violated at {pid}: before={before_pair}, after={after_pair}")

    before_point = next(p for p in before_state["collectionPoints"] if p["pointId"] == chosen_point_id)
    after_point = next(p for p in after_state["collectionPoints"] if p["pointId"] == chosen_point_id)
    before_shelter = next(s for s in before_state["shelters"] if s["shelterId"] == chosen_shelter_id)
    after_shelter = next(s for s in after_state["shelters"] if s["shelterId"] == chosen_shelter_id)

    if int(after_point["availableBlankets"]) != int(before_point["availableBlankets"]) - expected_delta_b:
        failures.append("Target point availableBlankets delta mismatch")
    if int(after_point["availableJackets"]) != int(before_point["availableJackets"]) - expected_delta_j:
        failures.append("Target point availableJackets delta mismatch")
    if int(after_point["reservedBlankets"]) != int(before_point["reservedBlankets"]) + expected_delta_b:
        failures.append("Target point reservedBlankets delta mismatch")
    if int(after_point["reservedJackets"]) != int(before_point["reservedJackets"]) + expected_delta_j:
        failures.append("Target point reservedJackets delta mismatch")

    if int(after_shelter["blanketsCommitted"]) != int(before_shelter["blanketsCommitted"]) + expected_delta_b:
        failures.append("Target shelter blanketsCommitted delta mismatch")
    if int(after_shelter["jacketsCommitted"]) != int(before_shelter["jacketsCommitted"]) + expected_delta_j:
        failures.append("Target shelter jacketsCommitted delta mismatch")

    for s in after_state.get("shelters", []):
        if int(s["blanketsCommitted"]) < 0 or int(s["jacketsCommitted"]) < 0:
            failures.append(f"Negative committed inventory on shelter {s['shelterId']}")

    return failures


def _run_same_bundle(
    base: str,
    before_state: dict[str, Any],
    concurrency: int,
    bundle_id: str | None,
    shelter_id: str | None,
    timeout: float,
) -> int:
    bundles = before_state.get("bundles", [])
    shelters = before_state.get("shelters", [])

    if bundle_id:
        matches = [b for b in bundles if b["bundleId"] == bundle_id]
        if not matches:
            print(f"ERROR: Bundle '{bundle_id}' not found.", file=sys.stderr)
            return 1
        target_bundle = matches[0]
        if target_bundle["status"] != "AVAILABLE":
            print(
                f"ERROR: Bundle '{bundle_id}' is {target_bundle['status']}, not AVAILABLE.",
                file=sys.stderr,
            )
            return 1
    else:
        avail = [b for b in bundles if b["status"] == "AVAILABLE"]
        if not avail:
            print(
                "ERROR: No AVAILABLE bundles found. Run POST /demo/reset with X-Admin-Key (or pass --reset --admin-key).",
                file=sys.stderr,
            )
            return 1
        target_bundle = avail[0]

    chosen_bundle_id = target_bundle["bundleId"]
    chosen_point_id = target_bundle["pointId"]
    chosen_shelter_id = shelter_id or shelters[0]["shelterId"]
    bundle_b = int(target_bundle["blankets"])
    bundle_j = int(target_bundle["jackets"])

    print(
        f"[race_test:same-bundle] Racing {concurrency} volunteers for bundle {chosen_bundle_id} "
        f"({bundle_b}B/{bundle_j}J at {chosen_point_id}) -> shelter {chosen_shelter_id}"
    )

    barrier = threading.Barrier(concurrency)
    run_tag = uuid.uuid4().hex[:8]

    def attempt(idx: int) -> dict[str, Any]:
        vol = f"race-vol-{idx + 1:02d}"
        req_id = f"race-{run_tag}-{idx + 1:02d}"
        barrier.wait()
        t0 = time.perf_counter()
        code, body, transport_err = _http_json(
            "POST",
            f"{base}/bundles/{chosen_bundle_id}/claim",
            payload={
                "volunteerId": vol,
                "shelterId": chosen_shelter_id,
                "requestId": req_id,
            },
            timeout=timeout,
        )
        elapsed_ms = round((time.perf_counter() - t0) * 1000, 1)
        classification = _classify_same_bundle_result(code, transport_err)
        return {
            "volunteer": vol,
            "bundleId": chosen_bundle_id,
            "status": code,
            "classification": classification,
            "body": body,
            "elapsedMs": elapsed_ms,
        }

    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        results = list(pool.map(attempt, range(concurrency)))

    winners = [r for r in results if r["classification"] == "WINNER"]
    expected_losers = [r for r in results if r["classification"] == "EXPECTED_LOSER_409"]
    unexpected_losers = [
        r for r in results if r["classification"] not in ("WINNER", "EXPECTED_LOSER_409")
    ]

    print("\n--- Race Results (same-bundle) ---")
    print(f"Total requests         : {concurrency}")
    print(f"200 OK winners         : {len(winners)}")
    print(f"409 Expected losers    : {len(expected_losers)}")
    print(f"Non-409 failure losers : {len(unexpected_losers)}")

    for w in winners:
        cid = (w["body"].get("claim") or {}).get("claimId", "?")
        print(f"  WINNER -> {w['volunteer']} (claimId={cid}, {w['elapsedMs']}ms)")
    for fail in unexpected_losers:
        print(
            f"  FAILURE [{fail['classification']}] -> {fail['volunteer']} "
            f"(HTTP {fail['status']}, {fail['elapsedMs']}ms): {json.dumps(fail['body'], default=str)}",
            file=sys.stderr,
        )

    post_status, after_state, post_err = _http_json("GET", f"{base}/state", timeout=timeout)
    if post_status != 200:
        print(
            f"ERROR: Post-race GET /state failed (status={post_status}, err={post_err}): {after_state}",
            file=sys.stderr,
        )
        return 1

    after_bundle = next(b for b in after_state["bundles"] if b["bundleId"] == chosen_bundle_id)

    failures: list[str] = []
    if unexpected_losers:
        failures.append(
            f"{len(unexpected_losers)} non-409 losing request(s) failed "
            f"({', '.join(sorted({f['classification'] for f in unexpected_losers}))})"
        )
    if len(winners) != 1:
        failures.append(f"Expected exactly 1 winner (200), got {len(winners)}")
    if len(expected_losers) != concurrency - 1:
        failures.append(f"Expected {concurrency - 1} expected losers (409), got {len(expected_losers)}")

    if after_bundle["status"] != "CLAIMED":
        failures.append(f"Expected bundle {chosen_bundle_id} status CLAIMED, got {after_bundle['status']}")
    if winners and after_bundle.get("claimedBy") != winners[0]["volunteer"]:
        failures.append(
            f"Bundle claimedBy={after_bundle.get('claimedBy')} does not match winner {winners[0]['volunteer']}"
        )

    failures.extend(
        _verify_common_invariants(
            before_state,
            after_state,
            chosen_point_id=chosen_point_id,
            chosen_shelter_id=chosen_shelter_id,
            expected_delta_b=bundle_b if winners else 0,
            expected_delta_j=bundle_j if winners else 0,
        )
    )

    print("\n--- Invariant Verification ---")
    if failures:
        for msg in failures:
            print(f"  FAIL: {msg}", file=sys.stderr)
        return 1

    print(
        f"  PASS: Conservation holds for all {len(after_state.get('collectionPoints', []))} collection points "
        f"(available + reserved + inTransit + delivered == pre-race total)."
    )
    print(
        f"  PASS: {chosen_point_id} moved exactly {bundle_b}B/{bundle_j}J from available -> reserved, "
        f"and {chosen_shelter_id} committed +{bundle_b}B/+{bundle_j}J."
    )
    return 0


def _run_spread(
    base: str,
    before_state: dict[str, Any],
    concurrency: int,
    point_id: str | None,
    shelter_id: str | None,
    timeout: float,
) -> int:
    bundles = before_state.get("bundles", [])
    shelters = before_state.get("shelters", [])

    avail_by_point: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for b in bundles:
        if b["status"] == "AVAILABLE":
            avail_by_point[b["pointId"]].append(b)

    if point_id:
        hub_bundles = avail_by_point.get(point_id, [])
        if not hub_bundles:
            print(
                f"ERROR: No AVAILABLE bundles at collection point '{point_id}'.",
                file=sys.stderr,
            )
            return 1
        chosen_point_id = point_id
    else:
        if not avail_by_point:
            print(
                "ERROR: No AVAILABLE bundles found at any collection point. "
                "Run POST /demo/reset with X-Admin-Key (or pass --reset --admin-key).",
                file=sys.stderr,
            )
            return 1
        # Pick the collection point with the most AVAILABLE bundles
        chosen_point_id = max(avail_by_point.keys(), key=lambda pid: len(avail_by_point[pid]))
        hub_bundles = avail_by_point[chosen_point_id]

    if len(hub_bundles) < concurrency:
        print(
            f"[race_test:spread] Requested {concurrency} bundles, but hub {chosen_point_id} has only "
            f"{len(hub_bundles)} AVAILABLE bundle(s); running with {len(hub_bundles)} concurrent claim(s)."
        )
    selected = hub_bundles[:concurrency]
    actual_n = len(selected)
    chosen_shelter_id = shelter_id or shelters[0]["shelterId"]

    total_sel_b = sum(int(b["blankets"]) for b in selected)
    total_sel_j = sum(int(b["jackets"]) for b in selected)
    bundle_ids_str = ", ".join(b["bundleId"] for b in selected)
    print(
        f"[race_test:spread] Firing {actual_n} concurrent claims at hub {chosen_point_id} "
        f"for distinct bundles [{bundle_ids_str}] ({total_sel_b}B/{total_sel_j}J) -> shelter {chosen_shelter_id}"
    )

    barrier = threading.Barrier(actual_n)
    run_tag = uuid.uuid4().hex[:8]

    def attempt(idx: int) -> dict[str, Any]:
        b = selected[idx]
        bid = b["bundleId"]
        vol = f"spread-vol-{idx + 1:02d}"
        req_id = f"spread-{run_tag}-{idx + 1:02d}"
        barrier.wait()
        t0 = time.perf_counter()
        code, body, transport_err = _http_json(
            "POST",
            f"{base}/bundles/{bid}/claim",
            payload={
                "volunteerId": vol,
                "shelterId": chosen_shelter_id,
                "requestId": req_id,
            },
            timeout=timeout,
        )
        elapsed_ms = round((time.perf_counter() - t0) * 1000, 1)
        classification = _classify_spread_result(code, transport_err)
        return {
            "volunteer": vol,
            "bundleId": bid,
            "blankets": int(b["blankets"]),
            "jackets": int(b["jackets"]),
            "status": code,
            "classification": classification,
            "body": body,
            "elapsedMs": elapsed_ms,
        }

    with ThreadPoolExecutor(max_workers=actual_n) as pool:
        results = list(pool.map(attempt, range(actual_n)))

    succeeded = [r for r in results if r["classification"] == "SUCCESS"]
    false_conflicts = [r for r in results if r["classification"] == "FALSE_CONFLICT"]
    other_failures = [
        r for r in results if r["classification"] not in ("SUCCESS", "FALSE_CONFLICT")
    ]

    print("\n--- Race Results (spread) ---")
    print(f"Total requests   : {actual_n}")
    print(f"200 OK succeeded : {len(succeeded)}")
    print(f"409 FALSE_CONFLICT: {len(false_conflicts)}")
    print(f"Other failures   : {len(other_failures)}")

    for s in succeeded:
        cid = (s["body"].get("claim") or {}).get("claimId", "?")
        print(f"  SUCCESS -> {s['bundleId']} by {s['volunteer']} (claimId={cid}, {s['elapsedMs']}ms)")
    for fc in false_conflicts:
        print(
            f"  FALSE_CONFLICT -> bundle={fc['bundleId']} volunteer={fc['volunteer']} "
            f"(HTTP 409, {fc['elapsedMs']}ms): {json.dumps(fc['body'], default=str)}",
            file=sys.stderr,
        )
    for fail in other_failures:
        print(
            f"  FAILURE [{fail['classification']}] -> bundle={fail['bundleId']} volunteer={fail['volunteer']} "
            f"(HTTP {fail['status']}, {fail['elapsedMs']}ms): {json.dumps(fail['body'], default=str)}",
            file=sys.stderr,
        )

    post_status, after_state, post_err = _http_json("GET", f"{base}/state", timeout=timeout)
    if post_status != 200:
        print(
            f"ERROR: Post-race GET /state failed (status={post_status}, err={post_err}): {after_state}",
            file=sys.stderr,
        )
        return 1

    after_bundles_by_id = {b["bundleId"]: b for b in after_state.get("bundles", [])}

    failures: list[str] = []
    if false_conflicts:
        fc_ids = ", ".join(fc["bundleId"] for fc in false_conflicts)
        failures.append(f"FALSE_CONFLICT on {len(false_conflicts)} bundle(s): {fc_ids}")
    if other_failures:
        failures.append(
            f"{len(other_failures)} non-200 failure(s) "
            f"({', '.join(sorted({f['classification'] for f in other_failures}))})"
        )
    if len(succeeded) != actual_n:
        failures.append(f"Expected all {actual_n} distinct-bundle claims to succeed (200), got {len(succeeded)}")

    for s in succeeded:
        ab = after_bundles_by_id.get(s["bundleId"])
        if not ab or ab["status"] != "CLAIMED" or ab.get("claimedBy") != s["volunteer"]:
            failures.append(
                f"Bundle {s['bundleId']} post-state mismatch: {ab}"
            )

    succeeded_b = sum(s["blankets"] for s in succeeded)
    succeeded_j = sum(s["jackets"] for s in succeeded)
    failures.extend(
        _verify_common_invariants(
            before_state,
            after_state,
            chosen_point_id=chosen_point_id,
            chosen_shelter_id=chosen_shelter_id,
            expected_delta_b=succeeded_b,
            expected_delta_j=succeeded_j,
        )
    )

    print("\n--- Invariant Verification ---")
    if failures:
        for msg in failures:
            print(f"  FAIL: {msg}", file=sys.stderr)
        return 1

    print(
        f"  PASS: All {actual_n} distinct-bundle claims at {chosen_point_id} succeeded with 0 false conflicts."
    )
    print(
        f"  PASS: Conservation holds for all {len(after_state.get('collectionPoints', []))} collection points "
        f"and {chosen_point_id} moved exactly {succeeded_b}B/{succeeded_j}J from available -> reserved."
    )
    return 0


def run_race(
    base_url: str,
    concurrency: int = 10,
    bundle_id: str | None = None,
    shelter_id: str | None = None,
    timeout: float = 15.0,
    reset: bool = False,
    admin_key: str | None = None,
    mode: str = "same-bundle",
    point_id: str | None = None,
) -> int:
    base = base_url.rstrip("/")
    print(f"[race_test] Target API: {base} (mode={mode})")

    before_state, rc = _maybe_reset_and_fetch_state(base, timeout, reset, admin_key)
    if before_state is None:
        return rc

    if mode == "spread":
        return _run_spread(
            base=base,
            before_state=before_state,
            concurrency=concurrency,
            point_id=point_id,
            shelter_id=shelter_id,
            timeout=timeout,
        )
    return _run_same_bundle(
        base=base,
        before_state=before_state,
        concurrency=concurrency,
        bundle_id=bundle_id,
        shelter_id=shelter_id,
        timeout=timeout,
    )


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Fire concurrent claim requests against Blanket Run HttpApiUrl and assert stock invariants."
    )
    parser.add_argument(
        "url",
        nargs="?",
        default=os.environ.get("BLANKET_RUN_API_URL"),
        help="Deployed HttpApiUrl (or set BLANKET_RUN_API_URL env var).",
    )
    parser.add_argument(
        "--mode",
        choices=["same-bundle", "spread"],
        default="same-bundle",
        help="Contention scenario: 'same-bundle' (default) or 'spread' (distinct bundles at one hub).",
    )
    parser.add_argument(
        "-n",
        "--concurrency",
        type=int,
        default=10,
        help="Concurrent requests (same-bundle) or max bundles at one hub (spread). Default: 10.",
    )
    parser.add_argument("--bundle-id", default=None, help="Specific AVAILABLE bundleId (same-bundle mode).")
    parser.add_argument("--point-id", default=None, help="Specific collection point hub (spread mode).")
    parser.add_argument("--shelter-id", default=None, help="Target shelterId (defaults to first shelter).")
    parser.add_argument("--timeout", type=float, default=15.0, help="Per-request HTTP timeout in seconds.")
    parser.add_argument(
        "--reset",
        action="store_true",
        help="Call POST /demo/reset (requires --admin-key or BLANKET_RUN_ADMIN_KEY) before racing.",
    )
    parser.add_argument(
        "--admin-key",
        default=os.environ.get("BLANKET_RUN_ADMIN_KEY"),
        help="Admin key sent as X-Admin-Key when --reset is used (or set BLANKET_RUN_ADMIN_KEY).",
    )
    args = parser.parse_args()

    if not args.url:
        parser.error("Provide the deployed HttpApiUrl as a positional argument or set BLANKET_RUN_API_URL.")
    if args.mode == "same-bundle" and args.concurrency < 2:
        parser.error("--concurrency must be at least 2 in same-bundle mode.")
    if args.mode == "spread" and args.concurrency < 1:
        parser.error("--concurrency must be at least 1 in spread mode.")

    return run_race(
        base_url=args.url,
        concurrency=args.concurrency,
        bundle_id=args.bundle_id,
        shelter_id=args.shelter_id,
        timeout=args.timeout,
        reset=args.reset,
        admin_key=args.admin_key,
        mode=args.mode,
        point_id=args.point_id,
    )


if __name__ == "__main__":
    raise SystemExit(main())
