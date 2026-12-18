#!/usr/bin/env python3
"""Concurrent claim race proof script against a live Blanket Run HTTP API.

Usage:
    python scripts/race_test.py https://<api-id>.execute-api.<region>.amazonaws.com/prod
    python scripts/race_test.py https://<api-id>.execute-api.<region>.amazonaws.com/prod -n 15 --reset --admin-key "$ADMIN_KEY"
    BLANKET_RUN_API_URL=https://... python scripts/race_test.py

Losing request classification:
    - HTTP 409 Conflict -> expected loser
    - Anything else (5xx, timeouts, network errors, non-409 4xx) -> unexpected failure
      reported with full response body/error; script exits non-zero.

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


def _classify_result(status: int, transport_error: str | None) -> str:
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


def run_race(
    base_url: str,
    concurrency: int = 10,
    bundle_id: str | None = None,
    shelter_id: str | None = None,
    timeout: float = 15.0,
    reset: bool = False,
    admin_key: str | None = None,
) -> int:
    base = base_url.rstrip("/")
    print(f"[race_test] Target API: {base}")

    if reset:
        if not admin_key:
            print(
                "ERROR: --reset requires --admin-key (or BLANKET_RUN_ADMIN_KEY env var) for X-Admin-Key.",
                file=sys.stderr,
            )
            return 1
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
            return 1
        print("[race_test] Demo state reset via POST /demo/reset (200 OK).")

    status, before_state, err = _http_json("GET", f"{base}/state", timeout=timeout)
    if status != 200:
        print(f"ERROR: GET /state returned status={status} (err={err}): {before_state}", file=sys.stderr)
        return 1

    bundles = before_state.get("bundles", [])
    shelters = before_state.get("shelters", [])
    if not shelters:
        print(
            "ERROR: No shelters found in /state. Run POST /demo/reset with X-Admin-Key (or pass --reset --admin-key).",
            file=sys.stderr,
        )
        return 1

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

    before_totals = _point_totals(before_state)
    before_point = next(p for p in before_state["collectionPoints"] if p["pointId"] == chosen_point_id)
    before_shelter = next(s for s in shelters if s["shelterId"] == chosen_shelter_id)

    print(
        f"[race_test] Racing {concurrency} volunteers for bundle {chosen_bundle_id} "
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
        classification = _classify_result(code, transport_err)
        return {
            "volunteer": vol,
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

    print("\n--- Race Results ---")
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

    # Fetch post-race state and verify invariants
    post_status, after_state, post_err = _http_json("GET", f"{base}/state", timeout=timeout)
    if post_status != 200:
        print(
            f"ERROR: Post-race GET /state failed (status={post_status}, err={post_err}): {after_state}",
            file=sys.stderr,
        )
        return 1

    after_totals = _point_totals(after_state)
    after_point = next(p for p in after_state["collectionPoints"] if p["pointId"] == chosen_point_id)
    after_shelter = next(s for s in after_state["shelters"] if s["shelterId"] == chosen_shelter_id)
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

    for pid, before_pair in before_totals.items():
        after_pair = after_totals.get(pid)
        if after_pair != before_pair:
            failures.append(f"Conservation violated at {pid}: before={before_pair}, after={after_pair}")

    if int(after_point["availableBlankets"]) != int(before_point["availableBlankets"]) - bundle_b:
        failures.append("Target point availableBlankets delta mismatch")
    if int(after_point["availableJackets"]) != int(before_point["availableJackets"]) - bundle_j:
        failures.append("Target point availableJackets delta mismatch")
    if int(after_point["reservedBlankets"]) != int(before_point["reservedBlankets"]) + bundle_b:
        failures.append("Target point reservedBlankets delta mismatch")
    if int(after_point["reservedJackets"]) != int(before_point["reservedJackets"]) + bundle_j:
        failures.append("Target point reservedJackets delta mismatch")

    if int(after_shelter["blanketsCommitted"]) != int(before_shelter["blanketsCommitted"]) + bundle_b:
        failures.append("Target shelter blanketsCommitted delta mismatch")
    if int(after_shelter["jacketsCommitted"]) != int(before_shelter["jacketsCommitted"]) + bundle_j:
        failures.append("Target shelter jacketsCommitted delta mismatch")

    for s in after_state.get("shelters", []):
        if int(s["blanketsCommitted"]) < 0 or int(s["jacketsCommitted"]) < 0:
            failures.append(f"Negative committed inventory on shelter {s['shelterId']}")

    print("\n--- Invariant Verification ---")
    if failures:
        for msg in failures:
            print(f"  FAIL: {msg}", file=sys.stderr)
        return 1

    print(
        f"  PASS: Conservation holds for all {len(after_totals)} collection points "
        f"(available + reserved + inTransit + delivered == pre-race total)."
    )
    print(
        f"  PASS: {chosen_point_id} moved exactly {bundle_b}B/{bundle_j}J from available -> reserved, "
        f"and {chosen_shelter_id} committed +{bundle_b}B/+{bundle_j}J."
    )
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Fire N concurrent claim requests against Blanket Run HttpApiUrl and assert stock invariants."
    )
    parser.add_argument(
        "url",
        nargs="?",
        default=os.environ.get("BLANKET_RUN_API_URL"),
        help="Deployed HttpApiUrl (or set BLANKET_RUN_API_URL env var).",
    )
    parser.add_argument(
        "-n",
        "--concurrency",
        type=int,
        default=10,
        help="Number of concurrent volunteer claim requests (default: 10).",
    )
    parser.add_argument("--bundle-id", default=None, help="Specific AVAILABLE bundleId to race on.")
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
    if args.concurrency < 2:
        parser.error("--concurrency must be at least 2.")

    return run_race(
        base_url=args.url,
        concurrency=args.concurrency,
        bundle_id=args.bundle_id,
        shelter_id=args.shelter_id,
        timeout=args.timeout,
        reset=args.reset,
        admin_key=args.admin_key,
    )


if __name__ == "__main__":
    raise SystemExit(main())
