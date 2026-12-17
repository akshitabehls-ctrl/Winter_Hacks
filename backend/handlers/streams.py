"""DynamoDB Streams Lambda handler for mid-route reconciliation and TTL lease expiry."""

from __future__ import annotations

from typing import Any

from core.models import ClaimStatus
from core.service import BlanketRunService
from core.store import DynamoStore
from handlers.ws import broadcast_ws

_SERVICE: BlanketRunService | None = None


def _get_service() -> BlanketRunService:
    global _SERVICE
    if _SERVICE is None:
        _SERVICE = BlanketRunService(DynamoStore(), broadcaster=broadcast_ws)
    return _SERVICE


def _ddb_str(image: dict[str, Any], key: str) -> str | None:
    val = image.get(key)
    return val.get("S") if isinstance(val, dict) else None


def lambda_handler(event: dict[str, Any], _context: Any, service: BlanketRunService | None = None) -> dict[str, Any]:
    svc = service or _get_service()
    reconciled_shelters = 0
    expired_claims = 0

    for record in event.get("Records", []):
        event_name = record.get("eventName")
        ddb = record.get("dynamodb", {})
        new_img = ddb.get("NewImage") or {}
        old_img = ddb.get("OldImage") or {}

        # Shelter need updated -> detect over-committed active claims and push reroute prompts
        if event_name == "MODIFY" and "shelterId" in new_img:
            shelter_id = _ddb_str(new_img, "shelterId")
            if shelter_id:
                svc.reconcile_shelter_change(shelter_id)
                reconciled_shelters += 1

        # Claims table TTL removal -> revert unconfirmed CLAIMED bundle back to AVAILABLE
        if event_name == "REMOVE" and "claimId" in old_img:
            old_status = _ddb_str(old_img, "status")
            claim_id = _ddb_str(old_img, "claimId")
            if claim_id and old_status == ClaimStatus.CLAIMED:
                svc.expire_claim_lease(claim_id)
                expired_claims += 1

    return {"reconciledShelters": reconciled_shelters, "expiredClaims": expired_claims}
