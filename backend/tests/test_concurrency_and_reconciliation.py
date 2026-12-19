"""Comprehensive correctness, concurrency, idempotency, lazy-expiry, and invariant tests.

Runs against BOTH MemoryStore and DynamoStore (via moto mock_aws).
"""

from __future__ import annotations

import json
import os
import random
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Iterator

import boto3
import pytest
from moto import mock_aws

BACKEND_DIR = Path(__file__).resolve().parents[1]
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from core.models import (
    BundleStatus,
    ClaimStatus,
    ConflictError,
    ContentionError,
    LedgerEvent,
    Urgency,
    ValidationError,
)
from core.service import BlanketRunService
from core.store import DynamoStore, MemoryStore
from handlers import api as api_handler
from handlers import streams as stream_handler


class FakeClock:
    def __init__(self, start: int = 1_750_000_000) -> None:
        self.now = start

    def __call__(self) -> int:
        return self.now

    def advance(self, seconds: int) -> None:
        self.now += seconds


def _create_moto_tables() -> None:
    ddb = boto3.client("dynamodb", region_name="ap-south-1")
    table_defs = [
        ("test-points", "pointId"),
        ("test-bundles", "bundleId"),
        ("test-shelters", "shelterId"),
        ("test-claims", "claimId"),
        ("test-ledger", "entryId"),
        ("test-idempotency", "requestId"),
    ]
    for name, pk in table_defs:
        ddb.create_table(
            TableName=name,
            KeySchema=[{"AttributeName": pk, "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": pk, "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )


@pytest.fixture(params=["memory", "dynamo"])
def svc_and_clock(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> Iterator[tuple[BlanketRunService, FakeClock]]:
    clock = FakeClock()
    if request.param == "memory":
        yield BlanketRunService(MemoryStore(), clock=clock), clock
        return

    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_SECURITY_TOKEN", "testing")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "ap-south-1")
    monkeypatch.setenv("COLLECTION_POINTS_TABLE", "test-points")
    monkeypatch.setenv("BUNDLES_TABLE", "test-bundles")
    monkeypatch.setenv("SHELTERS_TABLE", "test-shelters")
    monkeypatch.setenv("CLAIMS_TABLE", "test-claims")
    monkeypatch.setenv("LEDGER_TABLE", "test-ledger")
    monkeypatch.setenv("IDEMPOTENCY_TABLE", "test-idempotency")

    with mock_aws():
        _create_moto_tables()
        store = DynamoStore()
        store.reset_seed()
        yield BlanketRunService(store, clock=clock), clock


def _assert_invariants(
    svc: BlanketRunService,
    initial_totals: dict[str, tuple[int, int]],
) -> None:
    snap = svc.get_state()
    points = snap["collectionPoints"]
    shelters = snap["shelters"]

    total_reserved_b = 0
    total_reserved_j = 0
    total_transit_b = 0
    total_transit_j = 0
    total_point_del_b = 0
    total_point_del_j = 0

    for p in points:
        pid = p["pointId"]
        avail_b, avail_j = int(p["availableBlankets"]), int(p["availableJackets"])
        res_b, res_j = int(p["reservedBlankets"]), int(p["reservedJackets"])
        tr_b, tr_j = int(p["inTransitBlankets"]), int(p["inTransitJackets"])
        del_b, del_j = int(p["deliveredBlankets"]), int(p["deliveredJackets"])

        assert avail_b >= 0 and avail_j >= 0
        assert res_b >= 0 and res_j >= 0
        assert tr_b >= 0 and tr_j >= 0
        assert del_b >= 0 and del_j >= 0

        exp_b, exp_j = initial_totals[pid]
        assert avail_b + res_b + tr_b + del_b == exp_b, f"Blanket conservation failed at {pid}"
        assert avail_j + res_j + tr_j + del_j == exp_j, f"Jacket conservation failed at {pid}"

        total_reserved_b += res_b
        total_reserved_j += res_j
        total_transit_b += tr_b
        total_transit_j += tr_j
        total_point_del_b += del_b
        total_point_del_j += del_j

    total_committed_b = 0
    total_committed_j = 0
    total_shelter_del_b = 0
    total_shelter_del_j = 0

    for s in shelters:
        assert int(s["blanketsCommitted"]) >= 0, f"Negative blanketsCommitted at {s['shelterId']}"
        assert int(s["jacketsCommitted"]) >= 0, f"Negative jacketsCommitted at {s['shelterId']}"
        assert int(s["blanketsDelivered"]) >= 0
        assert int(s["jacketsDelivered"]) >= 0
        total_committed_b += int(s["blanketsCommitted"])
        total_committed_j += int(s["jacketsCommitted"])
        total_shelter_del_b += int(s["blanketsDelivered"])
        total_shelter_del_j += int(s["jacketsDelivered"])

    assert total_reserved_b + total_transit_b == total_committed_b
    assert total_reserved_j + total_transit_j == total_committed_j
    assert total_point_del_b == total_shelter_del_b
    assert total_point_del_j == total_shelter_del_j


def _initial_point_totals(svc: BlanketRunService) -> dict[str, tuple[int, int]]:
    return {
        p["pointId"]: (int(p["availableBlankets"]), int(p["availableJackets"]))
        for p in svc.get_state()["collectionPoints"]
    }


# ---------------------------------------------------------------------------
# 1. Lazy lease expiry (different shelter & same shelter takeover)
# ---------------------------------------------------------------------------
def test_expired_lease_is_claimable_immediately_and_stock_exact(
    svc_and_clock: tuple[BlanketRunService, FakeClock],
) -> None:
    svc, clock = svc_and_clock
    totals = _initial_point_totals(svc)

    # Volunteer 1 claims B-101 (16B/6J at CP-NORTH) for SH-HOPE with a 60s lease
    c1 = svc.claim_bundle("B-101", volunteer_id="vol-1", shelter_id="SH-HOPE", lease_seconds=60, request_id="req-1")
    assert c1["status"] == ClaimStatus.CLAIMED
    assert c1["ttlEpoch"] is None  # TTL not set on active claims

    # Advance clock past lease expiry (no TTL deletion needed!)
    clock.advance(61)

    # Volunteer 2 takes over B-101 immediately for a DIFFERENT shelter (SH-RAHAT)
    c2 = svc.claim_bundle("B-101", volunteer_id="vol-2", shelter_id="SH-RAHAT", lease_seconds=1200, request_id="req-2")
    assert c2["claimId"] != c1["claimId"]
    assert c2["volunteerId"] == "vol-2"
    assert c2["targetShelterId"] == "SH-RAHAT"

    # Old claim was atomically marked EXPIRED (with cleanup ttlEpoch set)
    old_claim = svc.store.get_claim(c1["claimId"])
    assert old_claim["status"] == ClaimStatus.EXPIRED
    assert old_claim["ttlEpoch"] is not None

    # Stock and shelter counters are exact
    _assert_invariants(svc, totals)
    assert svc.store.get_shelter("SH-HOPE")["blanketsCommitted"] == 0
    assert svc.store.get_shelter("SH-HOPE")["jacketsCommitted"] == 0
    assert svc.store.get_shelter("SH-RAHAT")["blanketsCommitted"] == 16
    assert svc.store.get_shelter("SH-RAHAT")["jacketsCommitted"] == 6

    # StockLedger contains LEASE_EXPIRED and CLAIM
    events = [e["eventType"] for e in svc.get_state()["ledger"]]
    assert LedgerEvent.LEASE_EXPIRED in events
    assert LedgerEvent.CLAIM in events

    # Volunteer 1 can no longer pick up or deliver the expired claim
    with pytest.raises(ConflictError):
        svc.pickup_claim(c1["claimId"], volunteer_id="vol-1")
    with pytest.raises(ConflictError):
        svc.deliver_claim(c1["claimId"], volunteer_id="vol-1", expected_version=c1["version"])


def test_expired_lease_takeover_for_same_shelter_keeps_counters_exact(
    svc_and_clock: tuple[BlanketRunService, FakeClock],
) -> None:
    svc, clock = svc_and_clock
    totals = _initial_point_totals(svc)

    c1 = svc.claim_bundle("B-201", volunteer_id="vol-a", shelter_id="SH-RAHAT", lease_seconds=30)
    clock.advance(31)

    # Same shelter takeover (tests DynamoDB single-item-per-tx constraint)
    c2 = svc.claim_bundle("B-201", volunteer_id="vol-b", shelter_id="SH-RAHAT", lease_seconds=600)
    assert c2["claimId"] != c1["claimId"]
    assert svc.store.get_claim(c1["claimId"])["status"] == ClaimStatus.EXPIRED
    assert svc.store.get_shelter("SH-RAHAT")["blanketsCommitted"] == 10
    assert svc.store.get_shelter("SH-RAHAT")["jacketsCommitted"] == 16
    _assert_invariants(svc, totals)


# ---------------------------------------------------------------------------
# 2. Unexpired lease returns 409 Conflict at API layer + stale version on claim ignored
# ---------------------------------------------------------------------------
def test_unexpired_lease_returns_409_at_api_layer(
    svc_and_clock: tuple[BlanketRunService, FakeClock],
) -> None:
    svc, clock = svc_and_clock

    # First claim succeeds (even if client passed a stale expectedVersion=999 on an AVAILABLE bundle)
    ok_resp = api_handler.lambda_handler(
        {
            "requestContext": {"http": {"method": "POST", "path": "/bundles/B-101/claim"}},
            "pathParameters": {"bundleId": "B-101"},
            "body": json.dumps(
                {
                    "volunteerId": "vol-1",
                    "shelterId": "SH-HOPE",
                    "expectedVersion": 999,
                    "leaseSeconds": 300,
                    "requestId": "req-api-1",
                }
            ),
        },
        None,
        service=svc,
    )
    assert ok_resp["statusCode"] == 200

    # Advance 100s (< 300s lease): still unexpired -> must return 409 with alternatives
    clock.advance(100)
    conflict_resp = api_handler.lambda_handler(
        {
            "requestContext": {"http": {"method": "POST", "path": "/bundles/B-101/claim"}},
            "pathParameters": {"bundleId": "B-101"},
            "body": json.dumps(
                {
                    "volunteerId": "vol-2",
                    "shelterId": "SH-HOPE",
                    "requestId": "req-api-2",
                }
            ),
        },
        None,
        service=svc,
    )
    assert conflict_resp["statusCode"] == 409
    body = json.loads(conflict_resp["body"])
    assert len(body["alternatives"]) >= 1
    assert all(a["bundleId"] != "B-101" for a in body["alternatives"])
    assert any(e["eventType"] == LedgerEvent.CONFLICT_BLOCKED for e in body["state"]["ledger"])


# ---------------------------------------------------------------------------
# 3. Idempotency: replayed requestId returns original success with no duplicate
# ---------------------------------------------------------------------------
def test_replayed_request_id_returns_original_result_without_duplicates(
    svc_and_clock: tuple[BlanketRunService, FakeClock],
) -> None:
    svc, _clock = svc_and_clock
    totals = _initial_point_totals(svc)

    # Replay claimBundle with identical requestId
    c1 = svc.claim_bundle("B-101", volunteer_id="vol-1", shelter_id="SH-HOPE", request_id="idem-claim-1")
    c1_replay = svc.claim_bundle("B-101", volunteer_id="vol-1", shelter_id="SH-HOPE", request_id="idem-claim-1")
    assert c1_replay["claimId"] == c1["claimId"]
    assert c1_replay["requestId"] == "idem-claim-1"
    assert len(svc.store.list_claims()) == 1
    _assert_invariants(svc, totals)

    # Reusing the same requestId for a different bundle raises ValidationError
    with pytest.raises(ValidationError):
        svc.claim_bundle("B-102", volunteer_id="vol-1", shelter_id="SH-HOPE", request_id="idem-claim-1")

    # Replay pickup with identical requestId
    p1 = svc.pickup_claim(c1["claimId"], volunteer_id="vol-1", expected_version=c1["version"], request_id="idem-pickup-1")
    p1_replay = svc.pickup_claim(c1["claimId"], volunteer_id="vol-1", expected_version=c1["version"], request_id="idem-pickup-1")
    assert p1_replay["version"] == p1["version"]
    assert p1_replay["status"] == ClaimStatus.IN_TRANSIT

    # Replay reroute with identical requestId (even though claim version already advanced!)
    r1 = svc.reroute_claim(
        c1["claimId"],
        new_shelter_id="SH-RAHAT",
        volunteer_id="vol-1",
        expected_version=p1["version"],
        request_id="idem-reroute-1",
    )
    r1_replay = svc.reroute_claim(
        c1["claimId"],
        new_shelter_id="SH-RAHAT",
        volunteer_id="vol-1",
        expected_version=p1["version"],
        request_id="idem-reroute-1",
    )
    assert r1_replay["targetShelterId"] == "SH-RAHAT"
    assert r1_replay["version"] == r1["version"]
    assert svc.store.get_shelter("SH-HOPE")["blanketsCommitted"] == 0
    assert svc.store.get_shelter("SH-RAHAT")["blanketsCommitted"] == 16

    # Replay deliver with identical requestId
    d1 = svc.deliver_claim(
        c1["claimId"],
        volunteer_id="vol-1",
        expected_version=r1["version"],
        request_id="idem-deliver-1",
    )
    d1_replay = svc.deliver_claim(
        c1["claimId"],
        volunteer_id="vol-1",
        expected_version=r1["version"],
        request_id="idem-deliver-1",
    )
    assert d1_replay["status"] == ClaimStatus.DELIVERED
    assert d1_replay["version"] == d1["version"]
    assert svc.store.get_shelter("SH-RAHAT")["blanketsDelivered"] == 16
    _assert_invariants(svc, totals)

    # Replay return_claim with identical requestId on a second bundle
    c2 = svc.claim_bundle("B-102", volunteer_id="vol-2", shelter_id="SH-HOPE", request_id="idem-claim-2")
    ret1 = svc.return_claim(c2["claimId"], volunteer_id="vol-2", expected_version=c2["version"], request_id="idem-ret-2")
    ret1_replay = svc.return_claim(c2["claimId"], volunteer_id="vol-2", expected_version=c2["version"], request_id="idem-ret-2")
    assert ret1_replay["status"] == ClaimStatus.RETURNED
    assert ret1_replay["version"] == ret1["version"]
    _assert_invariants(svc, totals)


# ---------------------------------------------------------------------------
# 4. Concurrency: 20+ threads claim the same bundle simultaneously; exactly 1 wins
# ---------------------------------------------------------------------------
def test_concurrency_24_threads_claim_same_bundle_exactly_one_wins() -> None:
    svc = BlanketRunService(MemoryStore())
    totals = _initial_point_totals(svc)
    n_threads = 24
    barrier = threading.Barrier(n_threads)

    def attempt(idx: int) -> tuple[str, Any]:
        barrier.wait()
        try:
            claim = svc.claim_bundle(
                bundle_id="B-101",
                volunteer_id=f"vol-{idx}",
                shelter_id="SH-HOPE",
                request_id=f"race-req-{idx}",
            )
            return ("ok", claim)
        except ConflictError as exc:
            return ("conflict", exc)

    with ThreadPoolExecutor(max_workers=n_threads) as pool:
        results = list(pool.map(attempt, range(n_threads)))

    winners = [r for kind, r in results if kind == "ok"]
    conflicts = [r for kind, r in results if kind == "conflict"]
    assert len(winners) == 1
    assert len(conflicts) == n_threads - 1
    assert len(svc.store.list_claims()) == 1
    _assert_invariants(svc, totals)


def test_concurrency_24_threads_takeover_expired_lease_exactly_one_wins() -> None:
    clock = FakeClock()
    svc = BlanketRunService(MemoryStore(), clock=clock)
    totals = _initial_point_totals(svc)

    initial = svc.claim_bundle("B-202", volunteer_id="vol-stale", shelter_id="SH-HOPE", lease_seconds=60)
    clock.advance(65)

    n_threads = 24
    barrier = threading.Barrier(n_threads)

    def attempt(idx: int) -> tuple[str, Any]:
        barrier.wait()
        try:
            claim = svc.claim_bundle(
                bundle_id="B-202",
                volunteer_id=f"reclaimer-{idx}",
                shelter_id="SH-RAHAT",
                request_id=f"reclaim-req-{idx}",
            )
            return ("ok", claim)
        except ConflictError as exc:
            return ("conflict", exc)

    with ThreadPoolExecutor(max_workers=n_threads) as pool:
        results = list(pool.map(attempt, range(n_threads)))

    winners = [r for kind, r in results if kind == "ok"]
    conflicts = [r for kind, r in results if kind == "conflict"]
    assert len(winners) == 1
    assert len(conflicts) == n_threads - 1
    assert svc.store.get_claim(initial["claimId"])["status"] == ClaimStatus.EXPIRED
    _assert_invariants(svc, totals)


def test_concurrency_dynamo_moto_20_threads_claim_same_bundle(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify DynamoStore under 20 concurrent threads via moto.

    Note: moto's in-memory DynamoDBBackend.transact_write_items does not hold an internal
    lock (unlike real AWS DynamoDB), so we wrap the mock client's transact_write_items in a
    lock to emulate server-side atomic commit serialization while all 20 threads race through
    BlanketRunService and DynamoStore reads/condition checks concurrently.
    """
    _setup_moto_env(monkeypatch)

    with mock_aws():
        _create_moto_tables()
        store = DynamoStore()
        store.reset_seed()

        tx_lock = threading.Lock()
        real_tx = store._client.transact_write_items

        def serialized_moto_tx(**kwargs: Any) -> Any:
            with tx_lock:
                return real_tx(**kwargs)

        monkeypatch.setattr(store._client, "transact_write_items", serialized_moto_tx)

        svc = BlanketRunService(store)
        totals = _initial_point_totals(svc)
        n_threads = 20
        barrier = threading.Barrier(n_threads)

        def attempt(idx: int) -> tuple[str, Any]:
            barrier.wait()
            try:
                claim = svc.claim_bundle(
                    bundle_id="B-101",
                    volunteer_id=f"ddb-vol-{idx}",
                    shelter_id="SH-HOPE",
                    request_id=f"ddb-race-{idx}",
                )
                return ("ok", claim)
            except ConflictError as exc:
                return ("conflict", exc)

        with ThreadPoolExecutor(max_workers=n_threads) as pool:
            results = list(pool.map(attempt, range(n_threads)))

        winners = [r for kind, r in results if kind == "ok"]
        conflicts = [r for kind, r in results if kind == "conflict"]
        assert len(winners) == 1
        assert len(conflicts) == n_threads - 1
        _assert_invariants(svc, totals)


# ---------------------------------------------------------------------------
# 5. Randomized invariant test (claims, expiries, pickups, reroutes, returns, deliveries)
# ---------------------------------------------------------------------------
def test_randomized_lifecycle_preserves_conservation_and_non_negative_invariants(
    svc_and_clock: tuple[BlanketRunService, FakeClock],
) -> None:
    svc, clock = svc_and_clock
    rng = random.Random(20260319)
    totals = _initial_point_totals(svc)

    bundle_ids = [b["bundleId"] for b in svc.store.list_bundles()]
    shelter_ids = [s["shelterId"] for s in svc.store.list_shelters()]
    volunteers = ["vol-a", "vol-b", "vol-c", "vol-d"]

    steps = 120
    for step in range(steps):
        action = rng.choice(["claim", "advance_time", "pickup", "reroute", "return", "deliver", "expire", "shelter_edit"])
        active_claims = [
            c for c in svc.store.list_claims() if c["status"] in (ClaimStatus.CLAIMED, ClaimStatus.IN_TRANSIT)
        ]

        try:
            if action == "claim":
                bid = rng.choice(bundle_ids)
                vol = rng.choice(volunteers)
                sid = rng.choice(shelter_ids)
                lease = rng.choice([30, 60, 300])
                svc.claim_bundle(bid, volunteer_id=vol, shelter_id=sid, lease_seconds=lease, request_id=f"rand-{step}")
            elif action == "advance_time":
                clock.advance(rng.choice([15, 45, 90]))
            elif action == "pickup" and active_claims:
                c = rng.choice(active_claims)
                svc.pickup_claim(c["claimId"], volunteer_id=c["volunteerId"], expected_version=c["version"], request_id=f"rand-{step}")
            elif action == "reroute" and active_claims:
                c = rng.choice(active_claims)
                others = [s for s in shelter_ids if s != c["targetShelterId"]]
                svc.reroute_claim(
                    c["claimId"],
                    new_shelter_id=rng.choice(others),
                    volunteer_id=c["volunteerId"],
                    expected_version=c["version"],
                    request_id=f"rand-{step}",
                )
            elif action == "return" and active_claims:
                c = rng.choice(active_claims)
                svc.return_claim(c["claimId"], volunteer_id=c["volunteerId"], expected_version=c["version"], request_id=f"rand-{step}")
            elif action == "deliver" and active_claims:
                c = rng.choice(active_claims)
                svc.deliver_claim(c["claimId"], volunteer_id=c["volunteerId"], expected_version=c["version"], request_id=f"rand-{step}")
            elif action == "expire" and active_claims:
                c = rng.choice(active_claims)
                svc.expire_claim_lease(c["claimId"])
            elif action == "shelter_edit":
                sid = rng.choice(shelter_ids)
                svc.update_shelter_need(
                    sid,
                    blankets_needed=rng.randint(0, 40),
                    jackets_needed=rng.randint(0, 30),
                    urgency=rng.choice([Urgency.LOW, Urgency.MEDIUM, Urgency.HIGH, Urgency.CRITICAL]),
                )
        except (ConflictError, ValidationError):
            pass

        _assert_invariants(svc, totals)


# ---------------------------------------------------------------------------
# 6. Stale-version delivery, reroute, and return fail cleanly
# ---------------------------------------------------------------------------
def test_stale_version_delivery_reroute_and_return_fail_cleanly(
    svc_and_clock: tuple[BlanketRunService, FakeClock],
) -> None:
    svc, _clock = svc_and_clock
    totals = _initial_point_totals(svc)

    claim = svc.claim_bundle("B-101", volunteer_id="vol-1", shelter_id="SH-HOPE", request_id="sv-1")
    stale_v = claim["version"]  # v1

    # Pickup advances claim version to v2
    picked = svc.pickup_claim(claim["claimId"], volunteer_id="vol-1", expected_version=stale_v)
    assert picked["version"] == stale_v + 1

    # Missing version fails with 400 ValidationError
    with pytest.raises(ValidationError):
        svc.deliver_claim(claim["claimId"], volunteer_id="vol-1", expected_version=None)
    with pytest.raises(ValidationError):
        svc.reroute_claim(claim["claimId"], new_shelter_id="SH-RAHAT", volunteer_id="vol-1", expected_version=None)
    with pytest.raises(ValidationError):
        svc.return_claim(claim["claimId"], volunteer_id="vol-1", expected_version=None)

    # Stale version fails with 409 Conflict at API layer for deliver, reroute, and return
    for endpoint, payload in [
        (f"/claims/{claim['claimId']}/deliver", {"volunteerId": "vol-1", "version": stale_v}),
        (f"/claims/{claim['claimId']}/reroute", {"volunteerId": "vol-1", "newShelterId": "SH-RAHAT", "version": stale_v}),
        (f"/claims/{claim['claimId']}/return", {"volunteerId": "vol-1", "version": stale_v}),
    ]:
        resp = api_handler.lambda_handler(
            {
                "requestContext": {"http": {"method": "POST", "path": endpoint}},
                "pathParameters": {"claimId": claim["claimId"]},
                "body": json.dumps(payload),
            },
            None,
            service=svc,
        )
        assert resp["statusCode"] == 409
        assert "Stale claim version" in json.loads(resp["body"])["error"]

    # State untouched; valid current version succeeds
    delivered = svc.deliver_claim(claim["claimId"], volunteer_id="vol-1", expected_version=picked["version"])
    assert delivered["status"] == ClaimStatus.DELIVERED
    _assert_invariants(svc, totals)


# ---------------------------------------------------------------------------
# 7. Reroute accept, return-to-hub, whole-bundle surplus, and urgent-spike reconciliation
# ---------------------------------------------------------------------------
def test_reroute_accept_and_return_to_hub_leave_counters_exact(
    svc_and_clock: tuple[BlanketRunService, FakeClock],
) -> None:
    svc, _clock = svc_and_clock
    totals = _initial_point_totals(svc)

    # Flow A: Claim -> Pickup (IN_TRANSIT) -> Shelter need drops -> Accept Reroute -> Deliver
    c1 = svc.claim_bundle("B-101", volunteer_id="vol-asha", shelter_id="SH-HOPE", request_id="rr-1")
    p1 = svc.pickup_claim(c1["claimId"], volunteer_id="vol-asha", expected_version=c1["version"])

    res = svc.update_shelter_need("SH-HOPE", blankets_needed=0, jackets_needed=0, urgency=Urgency.LOW)
    assert len(res["rerouteAlerts"]) == 1
    suggested = res["rerouteAlerts"][0]["prompt"]["suggestedShelter"]
    assert suggested is not None
    new_shelter_id = suggested["shelterId"]
    assert new_shelter_id != "SH-HOPE"

    # Volunteer sees updated claim version via polling and accepts reroute
    polled_c1 = svc.store.get_claim(c1["claimId"])
    assert polled_c1["pendingReroute"] is not None
    rerouted = svc.reroute_claim(
        c1["claimId"],
        new_shelter_id=new_shelter_id,
        volunteer_id="vol-asha",
        expected_version=polled_c1["version"],
        request_id="rr-accept-1",
    )
    assert rerouted["targetShelterId"] == new_shelter_id
    assert rerouted["pendingReroute"] is None
    assert svc.store.get_shelter("SH-HOPE")["blanketsCommitted"] == 0
    assert svc.store.get_shelter(new_shelter_id)["blanketsCommitted"] == 16
    _assert_invariants(svc, totals)

    delivered = svc.deliver_claim(c1["claimId"], volunteer_id="vol-asha", expected_version=rerouted["version"])
    assert delivered["status"] == ClaimStatus.DELIVERED
    assert svc.store.get_shelter(new_shelter_id)["blanketsCommitted"] == 0
    assert svc.store.get_shelter(new_shelter_id)["blanketsDelivered"] == 16
    assert svc.store.get_bundle("B-101")["status"] == BundleStatus.DELIVERED
    _assert_invariants(svc, totals)

    # Flow B: Claim -> Pickup (IN_TRANSIT) -> Return to Hub
    c2 = svc.claim_bundle("B-201", volunteer_id="vol-kabir", shelter_id="SH-ASHA", request_id="ret-1")
    p2 = svc.pickup_claim(c2["claimId"], volunteer_id="vol-kabir", expected_version=c2["version"])
    assert svc.store.get_point("CP-CENTRAL")["inTransitBlankets"] == 10

    returned = svc.return_claim(
        c2["claimId"],
        volunteer_id="vol-kabir",
        expected_version=p2["version"],
        request_id="ret-hub-1",
    )
    assert returned["status"] == ClaimStatus.RETURNED
    assert svc.store.get_bundle("B-201")["status"] == BundleStatus.AVAILABLE
    assert svc.store.get_point("CP-CENTRAL")["inTransitBlankets"] == 0
    assert svc.store.get_point("CP-CENTRAL")["availableBlankets"] == 24
    assert svc.store.get_shelter("SH-ASHA")["blanketsCommitted"] == 0
    assert svc.store.get_shelter("SH-ASHA")["jacketsCommitted"] == 0
    _assert_invariants(svc, totals)

    # Verify required StockLedger event types were recorded
    ledger_types = {e["eventType"] for e in svc.get_state()["ledger"]}
    assert LedgerEvent.CLAIM in ledger_types
    assert LedgerEvent.MIDROUTE_REROUTE in ledger_types
    assert LedgerEvent.RETURN_TO_HUB in ledger_types
    assert LedgerEvent.DELIVERED in ledger_types


def test_whole_bundle_surplus_flagged_and_urgent_spike_reconciles(
    svc_and_clock: tuple[BlanketRunService, FakeClock],
) -> None:
    svc, _clock = svc_and_clock
    totals = _initial_point_totals(svc)

    # SH-ASHA needs 15B/15J; claiming B-101 (16B/6J) creates 1B surplus (whole-bundle claim still succeeds!)
    c1 = svc.claim_bundle("B-101", volunteer_id="vol-1", shelter_id="SH-ASHA")
    assert c1["hasSurplus"] is True
    assert c1["surplusBlankets"] == 1
    assert c1["surplusJackets"] == 0
    assert c1["pendingReroute"] is not None
    assert c1["pendingReroute"]["type"] == "CLAIM_SURPLUS"
    _assert_invariants(svc, totals)

    # Another shelter (SH-SEVA) escalates to CRITICAL urgency -> prompts active claim heading to lower-urgency SH-ASHA
    c2 = svc.claim_bundle("B-201", volunteer_id="vol-2", shelter_id="SH-ASHA")
    p2 = svc.pickup_claim(c2["claimId"], volunteer_id="vol-2", expected_version=c2["version"])
    res = svc.update_shelter_need("SH-SEVA", blankets_needed=35, jackets_needed=25, urgency=Urgency.CRITICAL)
    assert any(a["claimId"] == p2["claimId"] for a in res["rerouteAlerts"])
    polled_c2 = svc.store.get_claim(p2["claimId"])
    assert polled_c2["pendingReroute"]["type"] == "URGENT_SHELTER_SPIKE"
    assert polled_c2["pendingReroute"]["suggestedShelter"]["shelterId"] == "SH-SEVA"
    _assert_invariants(svc, totals)


def test_pile_intake_parser_and_stream_reconciliation_idempotent(
    svc_and_clock: tuple[BlanketRunService, FakeClock],
) -> None:
    svc, _clock = svc_and_clock
    point_before = svc.store.get_point("CP-SOUTH")
    bundle = svc.create_bundle_from_pile("CP-SOUTH", "2 big bags: 12 wool blankets, 8 winter jackets, 3 torn")
    assert bundle["blankets"] == 12
    assert bundle["jackets"] == 8
    assert "3 damaged excluded" in bundle["notes"]
    point_after = svc.store.get_point("CP-SOUTH")
    assert point_after["availableBlankets"] == point_before["availableBlankets"] + 12
    assert point_after["availableJackets"] == point_before["availableJackets"] + 8

    with pytest.raises(ValidationError):
        svc.create_bundle_from_pile("CP-SOUTH", "empty box nothing usable")

    # Stream handler reconciles shelter need change idempotently and ignores TTL REMOVE events
    claim = svc.claim_bundle("B-101", volunteer_id="vol-1", shelter_id="SH-HOPE")
    svc.update_shelter_need("SH-HOPE", blankets_needed=0, jackets_needed=0, urgency=Urgency.LOW)
    v_after_api = svc.store.get_claim(claim["claimId"])["version"]

    stream_res = stream_handler.lambda_handler(
        {
            "Records": [
                {
                    "eventName": "MODIFY",
                    "dynamodb": {
                        "OldImage": {
                            "shelterId": {"S": "SH-HOPE"},
                            "blanketsNeeded": {"N": "28"},
                            "jacketsNeeded": {"N": "12"},
                            "urgency": {"S": Urgency.CRITICAL},
                        },
                        "NewImage": {
                            "shelterId": {"S": "SH-HOPE"},
                            "blanketsNeeded": {"N": "0"},
                            "jacketsNeeded": {"N": "0"},
                            "urgency": {"S": Urgency.LOW},
                        },
                    },
                },
                {
                    "eventName": "REMOVE",
                    "dynamodb": {
                        "OldImage": {
                            "claimId": {"S": claim["claimId"]},
                            "status": {"S": ClaimStatus.EXPIRED},
                        }
                    },
                },
            ]
        },
        None,
        service=svc,
    )
    assert stream_res["reconciledShelters"] == 1
    assert stream_res["ignoredTtlRemovals"] == 1
    # Repeated stream trigger did NOT needlessly bump claim version again
    assert svc.store.get_claim(claim["claimId"])["version"] == v_after_api


def test_concurrent_replayed_request_id_returns_single_claim() -> None:
    svc = BlanketRunService(MemoryStore())
    totals = _initial_point_totals(svc)
    n_threads = 10
    barrier = threading.Barrier(n_threads)

    def replay_same_req(_idx: int) -> dict[str, Any]:
        barrier.wait()
        return svc.claim_bundle(
            bundle_id="B-101",
            volunteer_id="vol-retry",
            shelter_id="SH-HOPE",
            request_id="same-retry-key-42",
        )

    with ThreadPoolExecutor(max_workers=n_threads) as pool:
        results = list(pool.map(replay_same_req, range(n_threads)))

    claim_ids = {r["claimId"] for r in results}
    assert len(claim_ids) == 1
    assert len(svc.store.list_claims()) == 1
    _assert_invariants(svc, totals)


def test_local_fastapi_server_http_endpoints() -> None:
    from fastapi.testclient import TestClient
    import local_server

    local_server.store.reset_seed()
    client = TestClient(local_server.app)

    state_resp = client.get("/state")
    assert state_resp.status_code == 200
    assert "serverTimeEpoch" in state_resp.json()

    c1 = client.post(
        "/bundles/B-101/claim",
        json={"volunteerId": "vol-http-1", "shelterId": "SH-HOPE", "requestId": "http-req-1"},
    )
    assert c1.status_code == 200
    claim = c1.json()["claim"]

    # Replay returns same claim
    c1_dup = client.post(
        "/bundles/B-101/claim",
        json={"volunteerId": "vol-http-1", "shelterId": "SH-HOPE", "requestId": "http-req-1"},
    )
    assert c1_dup.status_code == 200
    assert c1_dup.json()["claim"]["claimId"] == claim["claimId"]

    # Competing volunteer gets 409
    c2 = client.post(
        "/bundles/B-101/claim",
        json={"volunteerId": "vol-http-2", "shelterId": "SH-HOPE", "requestId": "http-req-2"},
    )
    assert c2.status_code == 409

    # Stale deliver fails with 409
    bad_deliv = client.post(
        f"/claims/{claim['claimId']}/deliver",
        json={"volunteerId": "vol-http-1", "version": 99},
    )
    assert bad_deliv.status_code == 409

    # Valid deliver succeeds with 200
    ok_deliv = client.post(
        f"/claims/{claim['claimId']}/deliver",
        json={"volunteerId": "vol-http-1", "version": claim["version"], "requestId": "http-del-1"},
    )
    assert ok_deliv.status_code == 200
    assert ok_deliv.json()["claim"]["status"] == ClaimStatus.DELIVERED


# ---------------------------------------------------------------------------
# 8. DynamoStore TransactionConflict retry (10-50ms jitter) & ConditionalCheckFailed
# ---------------------------------------------------------------------------
def _make_tx_canceled_error(reasons: list[dict[str, str]]) -> Any:
    from botocore.exceptions import ClientError

    return ClientError(
        {
            "Error": {
                "Code": "TransactionCanceledException",
                "Message": "Transaction cancelled",
            },
            "CancellationReasons": reasons,
        },
        "TransactWriteItems",
    )


def _setup_moto_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "ap-south-1")
    monkeypatch.setenv("COLLECTION_POINTS_TABLE", "test-points")
    monkeypatch.setenv("BUNDLES_TABLE", "test-bundles")
    monkeypatch.setenv("SHELTERS_TABLE", "test-shelters")
    monkeypatch.setenv("CLAIMS_TABLE", "test-claims")
    monkeypatch.setenv("LEDGER_TABLE", "test-ledger")
    monkeypatch.setenv("IDEMPOTENCY_TABLE", "test-idempotency")


def test_dynamo_transaction_conflict_retry_then_success(monkeypatch: pytest.MonkeyPatch) -> None:
    _setup_moto_env(monkeypatch)
    sleeps: list[float] = []

    with mock_aws():
        _create_moto_tables()
        store = DynamoStore(sleep_fn=sleeps.append)
        store.reset_seed()
        svc = BlanketRunService(store)
        totals = _initial_point_totals(svc)

        real_tx = store._client.transact_write_items
        call_count = 0

        def flaky_tx(**kwargs: Any) -> Any:
            nonlocal call_count
            call_count += 1
            if call_count <= 2:
                raise _make_tx_canceled_error([{"Code": "None"}, {"Code": "TransactionConflict"}])
            return real_tx(**kwargs)

        monkeypatch.setattr(store._client, "transact_write_items", flaky_tx)

        claim = svc.claim_bundle("B-101", volunteer_id="vol-retry-ok", shelter_id="SH-HOPE", request_id="txc-ok-1")
        assert claim["volunteerId"] == "vol-retry-ok"
        assert call_count == 3  # 1 initial + 2 retries
        assert len(sleeps) == 2
        assert all(0.01 <= s <= 0.06 for s in sleeps)
        _assert_invariants(svc, totals)

        # Idempotent replay returns original claim without calling transact_write_items again
        replay = svc.claim_bundle("B-101", volunteer_id="vol-retry-ok", shelter_id="SH-HOPE", request_id="txc-ok-1")
        assert replay["claimId"] == claim["claimId"]
        assert call_count == 3

        # Even if a concurrent identical requestId raced past pre-check and hit TransactionConflict,
        # the handler returns the original committed result instead of erroring
        monkeypatch.setattr(store, "_get_idempotency", lambda k, r: None)
        orig_get_idem = DynamoStore._get_idempotency

        def tx_conflict_after_commit(**_kwargs: Any) -> Any:
            monkeypatch.setattr(store, "_get_idempotency", lambda k, r: orig_get_idem(store, k, r))
            raise _make_tx_canceled_error([{"Code": "TransactionConflict"}])

        monkeypatch.setattr(store._client, "transact_write_items", tx_conflict_after_commit)
        # Put bundle back as AVAILABLE in-memory check? No, call tx_claim_bundle via _run_tx_with_conflict_retry
        outcome, cached = store._run_tx_with_conflict_retry(
            [],
            conflict_message="conflict",
            idempotency_key="CLAIM:txc-ok-1",
            resource_id="B-101",
        )
        assert outcome == "replay"
        assert cached is not None
        assert cached["claimId"] == claim["claimId"]


def test_dynamo_transaction_conflict_exhausted_returns_503_and_conditional_returns_409(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from fastapi.testclient import TestClient
    import local_server

    _setup_moto_env(monkeypatch)
    sleeps: list[float] = []

    with mock_aws():
        _create_moto_tables()
        # Default config: 5 max attempts, 10-60 ms jittered backoff
        store = DynamoStore(sleep_fn=sleeps.append)
        store.reset_seed()
        svc = BlanketRunService(store)

        call_count = 0

        def always_tx_conflict(**_kwargs: Any) -> Any:
            nonlocal call_count
            call_count += 1
            raise _make_tx_canceled_error([{"Code": "TransactionConflict"}])

        monkeypatch.setattr(store._client, "transact_write_items", always_tx_conflict)

        # Service layer raises ContentionError (NOT ConflictError)
        with pytest.raises(ContentionError) as exc_info:
            svc.claim_bundle("B-101", volunteer_id="vol-direct", shelter_id="SH-HOPE", request_id="txc-direct-1")
        assert not isinstance(exc_info.value, ConflictError)
        assert call_count == 5  # default max attempts = 5
        assert len(sleeps) == 4  # 4 backoff sleeps between 5 attempts
        assert all(0.01 <= s <= 0.06 for s in sleeps)
        # Must NOT log a false CONFLICT_BLOCKED entry
        assert all(e["eventType"] != LedgerEvent.CONFLICT_BLOCKED for e in svc.get_state()["ledger"])

        # API Lambda maps ContentionError to 503 + Retry-After: 1 with a busy message
        call_count = 0
        sleeps.clear()
        resp = api_handler.lambda_handler(
            {
                "requestContext": {"http": {"method": "POST", "path": "/bundles/B-101/claim"}},
                "pathParameters": {"bundleId": "B-101"},
                "body": json.dumps(
                    {"volunteerId": "vol-exhaust", "shelterId": "SH-HOPE", "requestId": "txc-fail-1"}
                ),
            },
            None,
            service=svc,
        )
        assert resp["statusCode"] == 503
        assert resp["headers"].get("Retry-After") == "1"
        body = json.loads(resp["body"])
        assert "busy" in body["error"].lower()
        assert "already claimed" not in body["error"].lower()
        assert call_count == 5
        assert len(sleeps) == 4

        # Configurable retry settings on DynamoStore (e.g. 2 max attempts, 20-30 ms)
        custom_sleeps: list[float] = []
        custom_store = DynamoStore(
            sleep_fn=custom_sleeps.append,
            tx_max_attempts=2,
            tx_backoff_min_s=0.02,
            tx_backoff_max_s=0.03,
        )
        custom_calls = 0

        def always_conflict_custom(**_kwargs: Any) -> Any:
            nonlocal custom_calls
            custom_calls += 1
            raise _make_tx_canceled_error([{"Code": "TransactionConflict"}])

        monkeypatch.setattr(custom_store._client, "transact_write_items", always_conflict_custom)
        with pytest.raises(ContentionError):
            BlanketRunService(custom_store).claim_bundle("B-101", volunteer_id="vol-cfg", shelter_id="SH-HOPE")
        assert custom_calls == 2
        assert len(custom_sleeps) == 1
        assert 0.02 <= custom_sleeps[0] <= 0.03

        # FastAPI local_server also maps ContentionError to 503 + Retry-After: 1
        orig_claim = local_server.service.claim_bundle

        def raise_contention(*_args: Any, **_kwargs: Any) -> Any:
            raise ContentionError("System is busy; please retry.", retry_after=1)

        monkeypatch.setattr(local_server.service, "claim_bundle", raise_contention)
        client = TestClient(local_server.app)
        r503 = client.post(
            "/bundles/B-101/claim",
            json={"volunteerId": "vol-local-503", "shelterId": "SH-HOPE", "requestId": "loc-503"},
        )
        assert r503.status_code == 503
        assert r503.headers.get("retry-after") == "1"
        assert "busy" in r503.json()["error"].lower()
        monkeypatch.setattr(local_server.service, "claim_bundle", orig_claim)

        # ConditionalCheckFailed must NOT sleep-retry; maps directly to 409 Conflict
        sleeps.clear()
        cond_calls = 0

        def always_cond_fail(**_kwargs: Any) -> Any:
            nonlocal cond_calls
            cond_calls += 1
            raise _make_tx_canceled_error([{"Code": "ConditionalCheckFailed"}])

        monkeypatch.setattr(store._client, "transact_write_items", always_cond_fail)
        resp2 = api_handler.lambda_handler(
            {
                "requestContext": {"http": {"method": "POST", "path": "/bundles/B-102/claim"}},
                "pathParameters": {"bundleId": "B-102"},
                "body": json.dumps({"volunteerId": "vol-cond", "shelterId": "SH-HOPE", "requestId": "cond-1"}),
            },
            None,
            service=svc,
        )
        assert resp2["statusCode"] == 409
        assert len(sleeps) == 0
        assert cond_calls <= 2  # at most 1 state-flip recheck, zero TransactionConflict backoff sleeps


def test_dynamo_snapshot_uses_consistent_read_and_paginates(monkeypatch: pytest.MonkeyPatch) -> None:
    _setup_moto_env(monkeypatch)

    with mock_aws():
        _create_moto_tables()
        store = DynamoStore()
        store.reset_seed()

        scan_calls: list[dict[str, Any]] = []

        # Wrap every table's scan method; force multi-page pagination on BundlesTable
        orig_bundles_scan = store._bundles.scan

        def paginated_bundles_scan(**kwargs: Any) -> dict[str, Any]:
            scan_calls.append({"table": "bundles", **kwargs})
            return orig_bundles_scan(Limit=2, **kwargs)

        monkeypatch.setattr(store._bundles, "scan", paginated_bundles_scan)

        for name, tbl in [
            ("points", store._points),
            ("shelters", store._shelters),
            ("claims", store._claims),
            ("ledger", store._ledger),
        ]:
            orig_scan = tbl.scan

            def make_spy(tname: str, fn: Any) -> Any:
                def spy(**kwargs: Any) -> dict[str, Any]:
                    scan_calls.append({"table": tname, **kwargs})
                    return fn(**kwargs)

                return spy

            monkeypatch.setattr(tbl, "scan", make_spy(name, orig_scan))

        snap = store.snapshot()
        assert len(snap["bundles"]) == 5
        bundle_scans = [c for c in scan_calls if c["table"] == "bundles"]
        assert len(bundle_scans) >= 3  # 5 items at Limit=2 spans 3 pages
        assert "ExclusiveStartKey" not in bundle_scans[0]
        assert all("ExclusiveStartKey" in c for c in bundle_scans[1:])
        # Every single scan call across all 5 tables used ConsistentRead=True
        assert all(c.get("ConsistentRead") is True for c in scan_calls)


# ---------------------------------------------------------------------------
# 9. Admin key protection on POST /demo/reset and POST /claims/{id}/expire
# ---------------------------------------------------------------------------
def test_admin_endpoints_require_matching_admin_key_in_lambda_and_fastapi(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from fastapi.testclient import TestClient
    import local_server

    svc = BlanketRunService(MemoryStore())
    claim = svc.claim_bundle("B-101", volunteer_id="vol-1", shelter_id="SH-HOPE")

    # 1. ADMIN_KEY unset -> 403 even if client sends an X-Admin-Key header
    monkeypatch.delenv("ADMIN_KEY", raising=False)
    for path in ["/demo/reset", f"/claims/{claim['claimId']}/expire"]:
        resp = api_handler.lambda_handler(
            {
                "requestContext": {"http": {"method": "POST", "path": path}},
                "headers": {"X-Admin-Key": "anything"},
                "pathParameters": {"claimId": claim["claimId"]} if "claims" in path else {},
            },
            None,
            service=svc,
        )
        assert resp["statusCode"] == 403

    # 2. ADMIN_KEY set -> missing or wrong header returns 403; matching header returns 200
    monkeypatch.setenv("ADMIN_KEY", "super-secret-admin-key")
    for bad_headers in [{}, {"X-Admin-Key": "wrong-key"}]:
        r_reset = api_handler.lambda_handler(
            {
                "requestContext": {"http": {"method": "POST", "path": "/demo/reset"}},
                "headers": bad_headers,
            },
            None,
            service=svc,
        )
        assert r_reset["statusCode"] == 403

        r_exp = api_handler.lambda_handler(
            {
                "requestContext": {"http": {"method": "POST", "path": f"/claims/{claim['claimId']}/expire"}},
                "pathParameters": {"claimId": claim["claimId"]},
                "headers": bad_headers,
            },
            None,
            service=svc,
        )
        assert r_exp["statusCode"] == 403

    # Valid lowercase header (as API Gateway HTTP API v2 sends) succeeds on /expire and /demo/reset
    ok_exp = api_handler.lambda_handler(
        {
            "requestContext": {"http": {"method": "POST", "path": f"/claims/{claim['claimId']}/expire"}},
            "pathParameters": {"claimId": claim["claimId"]},
            "headers": {"x-admin-key": "super-secret-admin-key"},
        },
        None,
        service=svc,
    )
    assert ok_exp["statusCode"] == 200
    assert json.loads(ok_exp["body"])["claim"]["status"] == ClaimStatus.EXPIRED

    ok_reset = api_handler.lambda_handler(
        {
            "requestContext": {"http": {"method": "POST", "path": "/demo/reset"}},
            "headers": {"X-Admin-Key": "super-secret-admin-key"},
        },
        None,
        service=svc,
    )
    assert ok_reset["statusCode"] == 200

    # 3. Same enforcement on local FastAPI server
    local_server.store.reset_seed()
    client = TestClient(local_server.app)
    http_claim = client.post(
        "/bundles/B-101/claim",
        json={"volunteerId": "vol-1", "shelterId": "SH-HOPE", "requestId": "adm-1"},
    ).json()["claim"]

    monkeypatch.delenv("ADMIN_KEY", raising=False)
    assert client.post("/demo/reset", headers={"X-Admin-Key": "super-secret-admin-key"}).status_code == 403
    assert (
        client.post(f"/claims/{http_claim['claimId']}/expire", headers={"X-Admin-Key": "super-secret-admin-key"}).status_code
        == 403
    )

    monkeypatch.setenv("ADMIN_KEY", "local-secret")
    assert client.post("/demo/reset").status_code == 403
    assert client.post("/demo/reset", headers={"X-Admin-Key": "wrong"}).status_code == 403
    assert client.post(f"/claims/{http_claim['claimId']}/expire", headers={"X-Admin-Key": "wrong"}).status_code == 403
    assert client.post(f"/claims/{http_claim['claimId']}/expire", headers={"X-Admin-Key": "local-secret"}).status_code == 200
    assert client.post("/demo/reset", headers={"X-Admin-Key": "local-secret"}).status_code == 200


# ---------------------------------------------------------------------------
# 10. scripts/race_test.py loser classification (409 vs 5xx / timeout) & admin reset
# ---------------------------------------------------------------------------
def test_race_script_classifies_non_409_losers_as_failures(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    import importlib.util

    script_path = Path(__file__).resolve().parents[2] / "scripts" / "race_test.py"
    spec = importlib.util.spec_from_file_location("race_test_mod", script_path)
    assert spec is not None and spec.loader is not None
    race_mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(race_mod)

    svc = BlanketRunService(MemoryStore())
    before_state = svc.get_state()
    claimed = svc.claim_bundle("B-101", volunteer_id="race-vol-01", shelter_id="SH-HOPE", request_id="r-1")
    after_state = svc.get_state()

    get_calls = 0

    def fake_http_json(
        method: str,
        url: str,
        payload: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        timeout: float = 15.0,
    ) -> tuple[int, dict[str, Any], str | None]:
        nonlocal get_calls
        if method == "GET" and url.endswith("/state"):
            get_calls += 1
            return (200, before_state if get_calls == 1 else after_state, None)
        if method == "POST" and url.endswith("/demo/reset"):
            if (headers or {}).get("X-Admin-Key") == "ok-key":
                return (200, {"state": before_state}, None)
            return (403, {"error": "Forbidden"}, None)
        assert payload is not None
        vol = payload["volunteerId"]
        if vol == "race-vol-01":
            return (200, {"claim": claimed}, None)
        if vol == "race-vol-02":
            return (502, {"error": "Bad Gateway from API"}, None)
        if vol == "race-vol-03":
            return (0, {"error": "Request timed out after 15.0s"}, "TIMEOUT")
        return (409, {"error": "Already claimed"}, None)

    monkeypatch.setattr(race_mod, "_http_json", fake_http_json)

    # Non-409 losers (502 + TIMEOUT) must cause non-zero exit and report response bodies on stderr
    rc = race_mod.run_race("https://example.invalid/prod", concurrency=5, reset=True, admin_key="ok-key")
    captured = capsys.readouterr()
    assert rc == 1
    assert "SERVER_5XX" in captured.err
    assert "Bad Gateway from API" in captured.err
    assert "TIMEOUT" in captured.err
    assert "Request timed out" in captured.err

    # --reset with wrong key fails cleanly before racing
    rc_bad_reset = race_mod.run_race("https://example.invalid/prod", concurrency=3, reset=True, admin_key="bad-key")
    assert rc_bad_reset == 1


def test_race_script_spread_mode_success_false_conflict_and_busy_503(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    import importlib.util

    script_path = Path(__file__).resolve().parents[2] / "scripts" / "race_test.py"
    spec = importlib.util.spec_from_file_location("race_test_spread_mod", script_path)
    assert spec is not None and spec.loader is not None
    race_mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(race_mod)

    # Scenario A: All AVAILABLE bundles at CP-NORTH succeed (requesting N=5 when hub has 2)
    svc = BlanketRunService(MemoryStore())
    before_state = svc.get_state()

    def ok_spread_http(
        method: str,
        url: str,
        payload: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        timeout: float = 15.0,
    ) -> tuple[int, dict[str, Any], str | None]:
        if method == "GET" and url.endswith("/state"):
            return (200, svc.get_state(), None)
        assert method == "POST" and "/bundles/" in url and payload is not None
        bid = url.split("/")[-2]
        claim = svc.claim_bundle(
            bid,
            volunteer_id=payload["volunteerId"],
            shelter_id=payload["shelterId"],
            request_id=payload["requestId"],
        )
        return (200, {"claim": claim}, None)

    monkeypatch.setattr(race_mod, "_http_json", ok_spread_http)
    rc_ok = race_mod.run_race("https://example.invalid/prod", concurrency=5, mode="spread")
    out_ok = capsys.readouterr()
    assert rc_ok == 0
    assert "Requested 5 bundles, but hub CP-NORTH has only 2 AVAILABLE bundle(s)" in out_ok.out
    assert "409 FALSE_CONFLICT: 0" in out_ok.out

    # Scenario B: One bundle gets 409 (FALSE_CONFLICT) -> reported with bundleId + body, exits non-zero
    svc_fc = BlanketRunService(MemoryStore())
    before_fc = svc_fc.get_state()
    claimed_101 = svc_fc.claim_bundle("B-101", volunteer_id="spread-vol-01", shelter_id="SH-HOPE")
    after_fc = svc_fc.get_state()
    get_fc = 0

    def false_conflict_http(
        method: str,
        url: str,
        payload: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        timeout: float = 15.0,
    ) -> tuple[int, dict[str, Any], str | None]:
        nonlocal get_fc
        if method == "GET" and url.endswith("/state"):
            get_fc += 1
            return (200, before_fc if get_fc == 1 else after_fc, None)
        bid = url.split("/")[-2]
        if bid == "B-101":
            return (200, {"claim": claimed_101}, None)
        return (409, {"error": "Bundle B-102 was already claimed concurrently."}, None)

    monkeypatch.setattr(race_mod, "_http_json", false_conflict_http)
    rc_fc = race_mod.run_race("https://example.invalid/prod", concurrency=5, mode="spread", point_id="CP-NORTH")
    out_fc = capsys.readouterr()
    assert rc_fc == 1
    assert "FALSE_CONFLICT" in out_fc.err
    assert "B-102" in out_fc.err
    assert "already claimed concurrently" in out_fc.err

    # Scenario C: One bundle gets 503 (BUSY_503) -> reported with bundleId + body, exits non-zero
    get_503 = 0

    def busy_503_http(
        method: str,
        url: str,
        payload: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        timeout: float = 15.0,
    ) -> tuple[int, dict[str, Any], str | None]:
        nonlocal get_503
        if method == "GET" and url.endswith("/state"):
            get_503 += 1
            return (200, before_fc if get_503 == 1 else after_fc, None)
        bid = url.split("/")[-2]
        if bid == "B-101":
            return (200, {"claim": claimed_101}, None)
        return (503, {"error": "System is busy handling concurrent hub updates", "retryAfter": 1}, None)

    monkeypatch.setattr(race_mod, "_http_json", busy_503_http)
    rc_503 = race_mod.run_race("https://example.invalid/prod", concurrency=5, mode="spread", point_id="CP-NORTH")
    out_503 = capsys.readouterr()
    assert rc_503 == 1
    assert "BUSY_503" in out_503.err
    assert "B-102" in out_503.err
    assert "System is busy" in out_503.err






