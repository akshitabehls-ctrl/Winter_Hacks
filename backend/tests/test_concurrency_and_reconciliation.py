"""Concurrency, mid-route reconciliation, TTL expiry, and SAM Lambda handler tests."""

from __future__ import annotations

import json
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

BACKEND_DIR = Path(__file__).resolve().parents[1]
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from core.models import BundleStatus, ClaimStatus, ConflictError, Urgency, ValidationError
from core.service import BlanketRunService
from core.store import MemoryStore
from handlers import api as api_handler
from handlers import streams as stream_handler


def make_service() -> BlanketRunService:
    return BlanketRunService(MemoryStore())


def test_simultaneous_claim_race_allows_exactly_one_winner() -> None:
    svc = make_service()
    before_point = svc.store.get_point("CP-NORTH")
    bundle = svc.store.get_bundle("B-101")

    def attempt_claim(idx: int) -> tuple[str, object]:
        try:
            claim = svc.claim_bundle(
                bundle_id="B-101",
                volunteer_id=f"vol-{idx}",
                shelter_id="SH-HOPE",
                expected_version=1,
            )
            return ("ok", claim)
        except ConflictError as exc:
            return ("conflict", exc)

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(attempt_claim, range(8)))

    winners = [r for kind, r in results if kind == "ok"]
    conflicts = [r for kind, r in results if kind == "conflict"]

    assert len(winners) == 1
    assert len(conflicts) == 7
    for exc in conflicts:
        assert isinstance(exc, ConflictError)
        assert len(exc.alternatives) >= 1
        assert all(alt["bundleId"] != "B-101" for alt in exc.alternatives)

    after_point = svc.store.get_point("CP-NORTH")
    assert after_point["availableBlankets"] == before_point["availableBlankets"] - bundle["blankets"]
    assert after_point["reservedBlankets"] == bundle["blankets"]
    shelter = svc.store.get_shelter("SH-HOPE")
    assert shelter["blanketsCommitted"] == bundle["blankets"]


def test_mid_route_shelter_change_triggers_reroute_and_reconciles() -> None:
    svc = make_service()
    claim = svc.claim_bundle("B-101", volunteer_id="vol-asha", shelter_id="SH-HOPE", expected_version=1)
    svc.pickup_claim(claim["claimId"], volunteer_id="vol-asha")

    # Shelter's need drops to zero while volunteer is IN_TRANSIT
    res = svc.update_shelter_need("SH-HOPE", blankets_needed=0, jackets_needed=0, urgency=Urgency.LOW)
    assert len(res["rerouteAlerts"]) == 1
    suggested = res["rerouteAlerts"][0]["prompt"]["suggestedShelter"]
    assert suggested is not None
    new_shelter_id = suggested["shelterId"]
    assert new_shelter_id != "SH-HOPE"

    # Volunteer accepts reroute
    claim_version = res["rerouteAlerts"][0]["claimVersion"]
    rerouted = svc.reroute_claim(
        claim["claimId"],
        new_shelter_id=new_shelter_id,
        volunteer_id="vol-asha",
        expected_version=claim_version,
    )
    assert rerouted["targetShelterId"] == new_shelter_id
    assert svc.store.get_shelter("SH-HOPE")["blanketsCommitted"] == 0
    assert svc.store.get_shelter(new_shelter_id)["blanketsCommitted"] == 16

    # Volunteer completes delivery at new shelter
    delivered = svc.deliver_claim(
        claim["claimId"],
        volunteer_id="vol-asha",
        expected_version=rerouted["version"],
    )
    assert delivered["status"] == ClaimStatus.DELIVERED
    assert svc.store.get_shelter(new_shelter_id)["blanketsCommitted"] == 0
    assert svc.store.get_shelter(new_shelter_id)["blanketsDelivered"] == 16
    assert svc.store.get_bundle("B-101")["status"] == BundleStatus.DELIVERED


def test_ttl_lease_expiry_restores_available_stock() -> None:
    svc = make_service()
    point_before = svc.store.get_point("CP-CENTRAL")
    claim = svc.claim_bundle("B-201", volunteer_id="vol-late", shelter_id="SH-RAHAT", expected_version=1)

    expired = svc.expire_claim_lease(claim["claimId"])
    assert expired["status"] == ClaimStatus.EXPIRED

    bundle_after = svc.store.get_bundle("B-201")
    assert bundle_after["status"] == BundleStatus.AVAILABLE
    assert bundle_after["version"] == 3
    assert bundle_after["claimedBy"] is None

    point_after = svc.store.get_point("CP-CENTRAL")
    assert point_after["availableBlankets"] == point_before["availableBlankets"]
    assert point_after["reservedBlankets"] == 0
    assert svc.store.get_shelter("SH-RAHAT")["blanketsCommitted"] == 0


def test_pile_intake_parser_creates_bundle_and_updates_point_stock() -> None:
    svc = make_service()
    point_before = svc.store.get_point("CP-SOUTH")
    bundle = svc.create_bundle_from_pile(
        "CP-SOUTH",
        "2 big bags: 12 wool blankets, 8 winter jackets, 3 torn",
    )
    assert bundle["blankets"] == 12
    assert bundle["jackets"] == 8
    assert "3 damaged excluded" in bundle["notes"]
    point_after = svc.store.get_point("CP-SOUTH")
    assert point_after["availableBlankets"] == point_before["availableBlankets"] + 12
    assert point_after["availableJackets"] == point_before["availableJackets"] + 8

    with pytest.raises(ValidationError):
        svc.create_bundle_from_pile("CP-SOUTH", "empty box nothing usable")


def test_sam_api_and_stream_lambda_handlers() -> None:
    svc = make_service()

    # Claim via API Lambda handler
    ok_resp = api_handler.lambda_handler(
        {
            "requestContext": {"http": {"method": "POST", "path": "/bundles/B-101/claim"}},
            "pathParameters": {"bundleId": "B-101"},
            "body": json.dumps({"volunteerId": "vol-1", "shelterId": "SH-HOPE", "expectedVersion": 1}),
        },
        None,
        service=svc,
    )
    assert ok_resp["statusCode"] == 200
    claim_id = json.loads(ok_resp["body"])["claim"]["claimId"]

    # Competing claim returns 409 with alternatives
    conflict_resp = api_handler.lambda_handler(
        {
            "requestContext": {"http": {"method": "POST", "path": "/bundles/B-101/claim"}},
            "pathParameters": {"bundleId": "B-101"},
            "body": json.dumps({"volunteerId": "vol-2", "shelterId": "SH-HOPE", "expectedVersion": 1}),
        },
        None,
        service=svc,
    )
    assert conflict_resp["statusCode"] == 409
    assert len(json.loads(conflict_resp["body"])["alternatives"]) >= 1

    # DynamoDB Streams Shelter MODIFY event reconciles routes idempotently;
    # TTL REMOVE events on ClaimsTable are cleanup-only (lazy expiry enforces leases)
    svc.store.update_shelter_need(
        "SH-HOPE",
        0,
        0,
        Urgency.LOW,
        {
            "entryId": "LED-TEST",
            "eventType": "SHELTER_NEED_UPDATED",
            "timestamp": "2026-12-18T00:00:00Z",
            "actor": "SH-HOPE",
            "summary": "need dropped",
            "details": {},
        },
    )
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
                            "claimId": {"S": claim_id},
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
    assert svc.store.get_claim(claim_id)["pendingReroute"] is not None
