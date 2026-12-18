"""DynamoDB Streams Lambda handler for mid-route shelter need reconciliation.

Note: Claim lease expiry is enforced lazily in the claim transaction
(`status = :avail OR leaseExpiresAt < :now`) rather than depending on DynamoDB TTL.
DynamoDB TTL on ClaimsTable is used solely to clean up old terminal claim records.
"""

from __future__ import annotations

from typing import Any

from core.service import BlanketRunService
from core.store import DynamoStore

_SERVICE: BlanketRunService | None = None


def _get_service() -> BlanketRunService:
    global _SERVICE
    if _SERVICE is None:
        _SERVICE = BlanketRunService(DynamoStore())
    return _SERVICE


def _ddb_str(image: dict[str, Any], key: str) -> str | None:
    val = image.get(key)
    return val.get("S") if isinstance(val, dict) else None


def _ddb_num(image: dict[str, Any], key: str) -> str | None:
    val = image.get(key)
    return val.get("N") if isinstance(val, dict) else None


def _shelter_need_changed(old_img: dict[str, Any], new_img: dict[str, Any]) -> bool:
    if not old_img:
        return True
    return (
        _ddb_num(old_img, "blanketsNeeded") != _ddb_num(new_img, "blanketsNeeded")
        or _ddb_num(old_img, "jacketsNeeded") != _ddb_num(new_img, "jacketsNeeded")
        or _ddb_str(old_img, "urgency") != _ddb_str(new_img, "urgency")
    )


def lambda_handler(event: dict[str, Any], _context: Any, service: BlanketRunService | None = None) -> dict[str, Any]:
    svc = service or _get_service()
    reconciled_shelters = 0
    ignored_ttl_removals = 0

    for record in event.get("Records", []):
        event_name = record.get("eventName")
        ddb = record.get("dynamodb", {})
        new_img = ddb.get("NewImage") or {}
        old_img = ddb.get("OldImage") or {}

        # Shelter need or urgency changed -> reconcile active routes idempotently
        if event_name == "MODIFY" and "shelterId" in new_img:
            if _shelter_need_changed(old_img, new_img):
                shelter_id = _ddb_str(new_img, "shelterId")
                if shelter_id:
                    svc.reconcile_shelter_change(shelter_id)
                    reconciled_shelters += 1

        # ClaimsTable TTL REMOVE is cleanup-only for old terminal records; lease expiry is lazy
        if event_name == "REMOVE" and "claimId" in old_img:
            ignored_ttl_removals += 1

    return {"reconciledShelters": reconciled_shelters, "ignoredTtlRemovals": ignored_ttl_removals}
