"""Storage abstraction with DynamoDB TransactWriteItems and thread-safe MemoryStore."""

from __future__ import annotations

import copy
import json
import os
import random
import threading
import time
import uuid
from typing import Any, Callable, Protocol

from .models import (
    BundleStatus,
    ClaimStatus,
    ConflictError,
    ContentionError,
    LedgerEvent,
    NotFoundError,
    ValidationError,
    utc_now_iso,
)
from .seed import build_seed_data

CLEANUP_TTL_SECONDS = 7 * 24 * 3600  # 7 days — DynamoDB TTL is cleanup-only, never lease enforcement
IDEMPOTENCY_TTL_SECONDS = 24 * 3600  # 24 hours retention for client requestId deduplication


class Store(Protocol):
    def snapshot(self) -> dict[str, list[dict[str, Any]]]: ...
    def get_bundle(self, bundle_id: str) -> dict[str, Any]: ...
    def get_shelter(self, shelter_id: str) -> dict[str, Any]: ...
    def get_claim(self, claim_id: str) -> dict[str, Any]: ...
    def get_point(self, point_id: str) -> dict[str, Any]: ...
    def list_bundles(self) -> list[dict[str, Any]]: ...
    def list_shelters(self) -> list[dict[str, Any]]: ...
    def list_claims(self) -> list[dict[str, Any]]: ...
    def create_bundle(self, bundle: dict[str, Any], ledger_entry: dict[str, Any]) -> dict[str, Any]: ...
    def tx_claim_bundle(
        self,
        bundle_id: str,
        volunteer_id: str,
        shelter_id: str,
        claim: dict[str, Any],
        ledger_entry: dict[str, Any],
        now_epoch: int,
        lease_expires_at: int,
        cleanup_ttl_epoch: int,
        expired_ledger_factory: Callable[[dict[str, Any]], dict[str, Any]],
        idempotency_key: str | None = None,
    ) -> dict[str, Any]: ...
    def tx_pickup_claim(
        self,
        claim_id: str,
        volunteer_id: str,
        ledger_entry: dict[str, Any],
        now_epoch: int,
        expected_version: int | None = None,
        idempotency_key: str | None = None,
        request_id: str | None = None,
    ) -> dict[str, Any]: ...
    def tx_deliver_claim(
        self,
        claim_id: str,
        volunteer_id: str,
        expected_version: int,
        ledger_entry: dict[str, Any],
        now_epoch: int,
        cleanup_ttl_epoch: int,
        idempotency_key: str | None = None,
        request_id: str | None = None,
    ) -> dict[str, Any]: ...
    def tx_reroute_claim(
        self,
        claim_id: str,
        new_shelter_id: str,
        volunteer_id: str,
        expected_version: int,
        ledger_entry: dict[str, Any],
        now_epoch: int,
        idempotency_key: str | None = None,
        request_id: str | None = None,
        has_surplus: bool = False,
        surplus_blankets: int = 0,
        surplus_jackets: int = 0,
    ) -> dict[str, Any]: ...
    def tx_return_or_expire_claim(
        self,
        claim_id: str,
        next_claim_status: str,
        ledger_entry: dict[str, Any],
        cleanup_ttl_epoch: int,
        volunteer_id: str | None = None,
        expected_version: int | None = None,
        now_epoch: int | None = None,
        idempotency_key: str | None = None,
        request_id: str | None = None,
    ) -> dict[str, Any]: ...
    def update_shelter_need(
        self,
        shelter_id: str,
        blankets_needed: int,
        jackets_needed: int,
        urgency: str,
        ledger_entry: dict[str, Any],
    ) -> dict[str, Any]: ...
    def save_claim_prompt(self, claim_id: str, prompt: dict[str, Any] | None) -> dict[str, Any] | None: ...
    def append_ledger(self, entry: dict[str, Any]) -> None: ...
    def reset_seed(self) -> None: ...


class MemoryStore:
    """Thread-safe in-memory store with identical transactional & lease semantics to DynamoDB."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._data: dict[str, dict[str, dict[str, Any]]] = {}
        self._ledger: list[dict[str, Any]] = []
        self._idempotency: dict[str, dict[str, Any]] = {}
        self.reset_seed()

    def reset_seed(self) -> None:
        with self._lock:
            seed = build_seed_data()
            self._data = {
                "points": {p["pointId"]: copy.deepcopy(p) for p in seed["collection_points"]},
                "bundles": {b["bundleId"]: copy.deepcopy(b) for b in seed["bundles"]},
                "shelters": {s["shelterId"]: copy.deepcopy(s) for s in seed["shelters"]},
                "claims": {c["claimId"]: copy.deepcopy(c) for c in seed["claims"]},
            }
            self._ledger = copy.deepcopy(seed["ledger"])
            self._idempotency = {}

    def _check_idempotency(self, idempotency_key: str | None, resource_id: str) -> dict[str, Any] | None:
        if not idempotency_key:
            return None
        record = self._idempotency.get(idempotency_key)
        if not record:
            return None
        if record["resourceId"] != resource_id:
            raise ValidationError(f"requestId was already used for a different resource ({record['resourceId']}).")
        return copy.deepcopy(record["result"])

    def _record_idempotency(self, idempotency_key: str | None, resource_id: str, result: dict[str, Any]) -> None:
        if idempotency_key:
            self._idempotency[idempotency_key] = {
                "resourceId": resource_id,
                "result": copy.deepcopy(result),
            }

    def snapshot(self) -> dict[str, list[dict[str, Any]]]:
        with self._lock:
            return {
                "collectionPoints": copy.deepcopy(list(self._data["points"].values())),
                "bundles": copy.deepcopy(list(self._data["bundles"].values())),
                "shelters": copy.deepcopy(list(self._data["shelters"].values())),
                "claims": copy.deepcopy(list(self._data["claims"].values())),
                "ledger": copy.deepcopy(list(reversed(self._ledger[-60:]))),
            }

    def get_bundle(self, bundle_id: str) -> dict[str, Any]:
        with self._lock:
            item = self._data["bundles"].get(bundle_id)
            if not item:
                raise NotFoundError(f"Bundle '{bundle_id}' not found")
            return copy.deepcopy(item)

    def get_shelter(self, shelter_id: str) -> dict[str, Any]:
        with self._lock:
            item = self._data["shelters"].get(shelter_id)
            if not item:
                raise NotFoundError(f"Shelter '{shelter_id}' not found")
            return copy.deepcopy(item)

    def get_claim(self, claim_id: str) -> dict[str, Any]:
        with self._lock:
            item = self._data["claims"].get(claim_id)
            if not item:
                raise NotFoundError(f"Claim '{claim_id}' not found")
            return copy.deepcopy(item)

    def get_point(self, point_id: str) -> dict[str, Any]:
        with self._lock:
            item = self._data["points"].get(point_id)
            if not item:
                raise NotFoundError(f"CollectionPoint '{point_id}' not found")
            return copy.deepcopy(item)

    def list_bundles(self) -> list[dict[str, Any]]:
        with self._lock:
            return copy.deepcopy(list(self._data["bundles"].values()))

    def list_shelters(self) -> list[dict[str, Any]]:
        with self._lock:
            return copy.deepcopy(list(self._data["shelters"].values()))

    def list_claims(self) -> list[dict[str, Any]]:
        with self._lock:
            return copy.deepcopy(list(self._data["claims"].values()))

    def create_bundle(self, bundle: dict[str, Any], ledger_entry: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            point = self._data["points"].get(bundle["pointId"])
            if not point:
                raise NotFoundError(f"CollectionPoint '{bundle['pointId']}' not found")
            self._data["bundles"][bundle["bundleId"]] = copy.deepcopy(bundle)
            point["availableBlankets"] += int(bundle["blankets"])
            point["availableJackets"] += int(bundle["jackets"])
            self._ledger.append(copy.deepcopy(ledger_entry))
            return copy.deepcopy(bundle)

    def tx_claim_bundle(
        self,
        bundle_id: str,
        volunteer_id: str,
        shelter_id: str,
        claim: dict[str, Any],
        ledger_entry: dict[str, Any],
        now_epoch: int,
        lease_expires_at: int,
        cleanup_ttl_epoch: int,
        expired_ledger_factory: Callable[[dict[str, Any]], dict[str, Any]],
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            replay = self._check_idempotency(idempotency_key, bundle_id)
            if replay is not None:
                return replay

            bundle = self._data["bundles"].get(bundle_id)
            if not bundle:
                raise NotFoundError(f"Bundle '{bundle_id}' not found")
            shelter = self._data["shelters"].get(shelter_id)
            if not shelter:
                raise NotFoundError(f"Shelter '{shelter_id}' not found")
            point = self._data["points"].get(bundle["pointId"])
            if not point:
                raise NotFoundError(f"CollectionPoint '{bundle['pointId']}' not found")

            is_available = bundle["status"] == BundleStatus.AVAILABLE
            lease_exp = bundle.get("leaseExpiresAt")
            is_expired_lease = (
                bundle["status"] == BundleStatus.CLAIMED
                and lease_exp is not None
                and int(lease_exp) < now_epoch
            )

            if not is_available and not is_expired_lease:
                raise ConflictError(
                    f"Bundle {bundle_id} is currently {bundle['status']} "
                    f"(claimed by {bundle.get('claimedBy') or 'another volunteer'})."
                )

            qty_b = int(bundle["blankets"])
            qty_j = int(bundle["jackets"])

            if is_expired_lease:
                old_claim_id = bundle.get("claimId")
                old_claim = self._data["claims"].get(old_claim_id) if old_claim_id else None
                if not old_claim or old_claim["status"] != ClaimStatus.CLAIMED:
                    raise ConflictError(f"Bundle {bundle_id} lease state changed concurrently.")
                old_shelter = self._data["shelters"].get(old_claim["targetShelterId"])
                if not old_shelter:
                    raise NotFoundError(f"Shelter '{old_claim['targetShelterId']}' not found")
                if point["reservedBlankets"] < qty_b or point["reservedJackets"] < qty_j:
                    raise ConflictError(f"Insufficient reserved inventory at {point['pointId']} for takeover.")
                if old_shelter["blanketsCommitted"] < qty_b or old_shelter["jacketsCommitted"] < qty_j:
                    raise ConflictError(f"Shelter {old_shelter['shelterId']} committed inventory underflow.")

                # Expire old claim and swap shelter commitment atomically; point reserved stays exact
                old_claim["status"] = ClaimStatus.EXPIRED
                old_claim["version"] = int(old_claim.get("version", 1)) + 1
                old_claim["leaseExpiresAt"] = None
                old_claim["pendingReroute"] = None
                old_claim["reroutePrompt"] = None
                old_claim["ttlEpoch"] = cleanup_ttl_epoch

                old_shelter["blanketsCommitted"] -= qty_b
                old_shelter["jacketsCommitted"] -= qty_j
                shelter["blanketsCommitted"] += qty_b
                shelter["jacketsCommitted"] += qty_j

                self._ledger.append(copy.deepcopy(expired_ledger_factory(old_claim)))
            else:
                if point["availableBlankets"] < qty_b or point["availableJackets"] < qty_j:
                    raise ConflictError(f"Insufficient available inventory at {point['pointId']}.")
                point["availableBlankets"] -= qty_b
                point["availableJackets"] -= qty_j
                point["reservedBlankets"] += qty_b
                point["reservedJackets"] += qty_j

                shelter["blanketsCommitted"] += qty_b
                shelter["jacketsCommitted"] += qty_j

            bundle["status"] = BundleStatus.CLAIMED
            bundle["version"] = int(bundle["version"]) + 1
            bundle["claimedBy"] = volunteer_id
            bundle["claimId"] = claim["claimId"]
            bundle["leaseExpiresAt"] = lease_expires_at

            self._data["claims"][claim["claimId"]] = copy.deepcopy(claim)
            self._ledger.append(copy.deepcopy(ledger_entry))
            self._record_idempotency(idempotency_key, bundle_id, claim)
            return copy.deepcopy(claim)

    def tx_pickup_claim(
        self,
        claim_id: str,
        volunteer_id: str,
        ledger_entry: dict[str, Any],
        now_epoch: int,
        expected_version: int | None = None,
        idempotency_key: str | None = None,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            replay = self._check_idempotency(idempotency_key, claim_id)
            if replay is not None:
                return replay

            claim = self._data["claims"].get(claim_id)
            if not claim:
                raise NotFoundError(f"Claim '{claim_id}' not found")
            if claim["status"] != ClaimStatus.CLAIMED:
                raise ConflictError(f"Claim {claim_id} cannot be picked up from status {claim['status']}.")
            if claim["volunteerId"] != volunteer_id:
                raise ConflictError(f"Claim {claim_id} belongs to {claim['volunteerId']}.")
            if expected_version is not None and int(claim.get("version", 1)) != expected_version:
                raise ConflictError(
                    f"Stale claim version for {claim_id} (expected v{expected_version}, current v{claim.get('version', 1)})."
                )
            lease_exp = claim.get("leaseExpiresAt")
            if lease_exp is not None and int(lease_exp) < now_epoch:
                raise ConflictError(f"Claim {claim_id} pickup lease has expired.")

            bundle = self._data["bundles"][claim["bundleId"]]
            point = self._data["points"][bundle["pointId"]]
            qty_b = int(claim["blankets"])
            qty_j = int(claim["jackets"])
            if point["reservedBlankets"] < qty_b or point["reservedJackets"] < qty_j:
                raise ConflictError(f"Reserved inventory mismatch at {point['pointId']}.")

            claim["status"] = ClaimStatus.IN_TRANSIT
            claim["version"] = int(claim.get("version", 1)) + 1
            claim["leaseExpiresAt"] = None
            claim["pickedUpAt"] = utc_now_iso()
            if request_id is not None:
                claim["lastRequestId"] = request_id

            bundle["status"] = BundleStatus.IN_TRANSIT
            bundle["version"] = int(bundle["version"]) + 1
            bundle["leaseExpiresAt"] = None

            point["reservedBlankets"] -= qty_b
            point["reservedJackets"] -= qty_j
            point["inTransitBlankets"] += qty_b
            point["inTransitJackets"] += qty_j

            self._ledger.append(copy.deepcopy(ledger_entry))
            self._record_idempotency(idempotency_key, claim_id, claim)
            return copy.deepcopy(claim)

    def tx_deliver_claim(
        self,
        claim_id: str,
        volunteer_id: str,
        expected_version: int,
        ledger_entry: dict[str, Any],
        now_epoch: int,
        cleanup_ttl_epoch: int,
        idempotency_key: str | None = None,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            replay = self._check_idempotency(idempotency_key, claim_id)
            if replay is not None:
                return replay

            claim = self._data["claims"].get(claim_id)
            if not claim:
                raise NotFoundError(f"Claim '{claim_id}' not found")
            if claim["status"] not in (ClaimStatus.CLAIMED, ClaimStatus.IN_TRANSIT):
                raise ConflictError(f"Claim {claim_id} cannot be delivered from status {claim['status']}.")
            if claim["volunteerId"] != volunteer_id:
                raise ConflictError(f"Claim {claim_id} belongs to {claim['volunteerId']}.")
            current_ver = int(claim.get("version", 1))
            if current_ver != expected_version:
                raise ConflictError(
                    f"Stale claim version for {claim_id} (expected v{expected_version}, current v{current_ver}). Refresh and retry."
                )
            if claim["status"] == ClaimStatus.CLAIMED:
                lease_exp = claim.get("leaseExpiresAt")
                if lease_exp is not None and int(lease_exp) < now_epoch:
                    raise ConflictError(f"Claim {claim_id} pickup lease has expired.")

            bundle = self._data["bundles"][claim["bundleId"]]
            point = self._data["points"][bundle["pointId"]]
            shelter = self._data["shelters"][claim["targetShelterId"]]
            qty_b = int(claim["blankets"])
            qty_j = int(claim["jackets"])

            if claim["status"] == ClaimStatus.CLAIMED:
                if point["reservedBlankets"] < qty_b or point["reservedJackets"] < qty_j:
                    raise ConflictError(f"Reserved inventory mismatch at {point['pointId']}.")
                point["reservedBlankets"] -= qty_b
                point["reservedJackets"] -= qty_j
            else:
                if point["inTransitBlankets"] < qty_b or point["inTransitJackets"] < qty_j:
                    raise ConflictError(f"In-transit inventory mismatch at {point['pointId']}.")
                point["inTransitBlankets"] -= qty_b
                point["inTransitJackets"] -= qty_j

            if shelter["blanketsCommitted"] < qty_b or shelter["jacketsCommitted"] < qty_j:
                raise ConflictError(f"Shelter {shelter['shelterId']} committed inventory underflow.")

            point["deliveredBlankets"] += qty_b
            point["deliveredJackets"] += qty_j

            shelter["blanketsCommitted"] -= qty_b
            shelter["jacketsCommitted"] -= qty_j
            shelter["blanketsDelivered"] += qty_b
            shelter["jacketsDelivered"] += qty_j

            claim["status"] = ClaimStatus.DELIVERED
            claim["version"] = current_ver + 1
            claim["deliveredAt"] = utc_now_iso()
            claim["leaseExpiresAt"] = None
            claim["pendingReroute"] = None
            claim["reroutePrompt"] = None
            claim["ttlEpoch"] = cleanup_ttl_epoch
            if request_id is not None:
                claim["lastRequestId"] = request_id

            bundle["status"] = BundleStatus.DELIVERED
            bundle["version"] = int(bundle["version"]) + 1
            bundle["leaseExpiresAt"] = None

            self._ledger.append(copy.deepcopy(ledger_entry))
            self._record_idempotency(idempotency_key, claim_id, claim)
            return copy.deepcopy(claim)

    def tx_reroute_claim(
        self,
        claim_id: str,
        new_shelter_id: str,
        volunteer_id: str,
        expected_version: int,
        ledger_entry: dict[str, Any],
        now_epoch: int,
        idempotency_key: str | None = None,
        request_id: str | None = None,
        has_surplus: bool = False,
        surplus_blankets: int = 0,
        surplus_jackets: int = 0,
    ) -> dict[str, Any]:
        with self._lock:
            replay = self._check_idempotency(idempotency_key, claim_id)
            if replay is not None:
                return replay

            claim = self._data["claims"].get(claim_id)
            if not claim:
                raise NotFoundError(f"Claim '{claim_id}' not found")
            if claim["status"] not in (ClaimStatus.CLAIMED, ClaimStatus.IN_TRANSIT):
                raise ConflictError(f"Claim {claim_id} is {claim['status']} and cannot be rerouted.")
            if claim["volunteerId"] != volunteer_id:
                raise ConflictError(f"Claim {claim_id} belongs to {claim['volunteerId']}.")
            current_ver = int(claim.get("version", 1))
            if current_ver != expected_version:
                raise ConflictError(
                    f"Stale claim version for {claim_id} (expected v{expected_version}, current v{current_ver}). Refresh and retry."
                )
            if claim["status"] == ClaimStatus.CLAIMED:
                lease_exp = claim.get("leaseExpiresAt")
                if lease_exp is not None and int(lease_exp) < now_epoch:
                    raise ConflictError(f"Claim {claim_id} pickup lease has expired.")
            if claim["targetShelterId"] == new_shelter_id:
                raise ValidationError(f"Claim {claim_id} is already routed to {new_shelter_id}.")

            old_shelter = self._data["shelters"].get(claim["targetShelterId"])
            new_shelter = self._data["shelters"].get(new_shelter_id)
            if not old_shelter or not new_shelter:
                raise NotFoundError("Target shelter not found")

            qty_b = int(claim["blankets"])
            qty_j = int(claim["jackets"])
            if old_shelter["blanketsCommitted"] < qty_b or old_shelter["jacketsCommitted"] < qty_j:
                raise ConflictError(f"Shelter {old_shelter['shelterId']} committed inventory underflow.")

            old_shelter["blanketsCommitted"] -= qty_b
            old_shelter["jacketsCommitted"] -= qty_j
            new_shelter["blanketsCommitted"] += qty_b
            new_shelter["jacketsCommitted"] += qty_j

            bundle = self._data["bundles"][claim["bundleId"]]
            bundle["version"] = int(bundle["version"]) + 1

            claim["previousShelterId"] = claim["targetShelterId"]
            claim["targetShelterId"] = new_shelter_id
            claim["version"] = current_ver + 1
            claim["pendingReroute"] = None
            claim["reroutePrompt"] = None
            claim["hasSurplus"] = bool(has_surplus)
            claim["surplusBlankets"] = int(surplus_blankets)
            claim["surplusJackets"] = int(surplus_jackets)
            if request_id is not None:
                claim["lastRequestId"] = request_id
            self._ledger.append(copy.deepcopy(ledger_entry))
            self._record_idempotency(idempotency_key, claim_id, claim)
            return copy.deepcopy(claim)

    def tx_return_or_expire_claim(
        self,
        claim_id: str,
        next_claim_status: str,
        ledger_entry: dict[str, Any],
        cleanup_ttl_epoch: int,
        volunteer_id: str | None = None,
        expected_version: int | None = None,
        now_epoch: int | None = None,
        idempotency_key: str | None = None,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            replay = self._check_idempotency(idempotency_key, claim_id)
            if replay is not None:
                return replay

            claim = self._data["claims"].get(claim_id)
            if not claim:
                raise NotFoundError(f"Claim '{claim_id}' not found")
            if next_claim_status == ClaimStatus.EXPIRED:
                if claim["status"] != ClaimStatus.CLAIMED:
                    raise ConflictError(f"Claim {claim_id} cannot expire from status {claim['status']}.")
            elif claim["status"] not in (ClaimStatus.CLAIMED, ClaimStatus.IN_TRANSIT):
                raise ConflictError(f"Claim {claim_id} already finalized ({claim['status']}).")

            if volunteer_id is not None and claim["volunteerId"] != volunteer_id:
                raise ConflictError(f"Claim {claim_id} belongs to {claim['volunteerId']}.")
            current_ver = int(claim.get("version", 1))
            if expected_version is not None and current_ver != expected_version:
                raise ConflictError(
                    f"Stale claim version for {claim_id} (expected v{expected_version}, current v{current_ver}). Refresh and retry."
                )

            bundle = self._data["bundles"][claim["bundleId"]]
            point = self._data["points"][bundle["pointId"]]
            shelter = self._data["shelters"][claim["targetShelterId"]]
            qty_b = int(claim["blankets"])
            qty_j = int(claim["jackets"])

            if claim["status"] == ClaimStatus.CLAIMED:
                if point["reservedBlankets"] < qty_b or point["reservedJackets"] < qty_j:
                    raise ConflictError(f"Reserved inventory mismatch at {point['pointId']}.")
                point["reservedBlankets"] -= qty_b
                point["reservedJackets"] -= qty_j
            else:
                if point["inTransitBlankets"] < qty_b or point["inTransitJackets"] < qty_j:
                    raise ConflictError(f"In-transit inventory mismatch at {point['pointId']}.")
                point["inTransitBlankets"] -= qty_b
                point["inTransitJackets"] -= qty_j

            if shelter["blanketsCommitted"] < qty_b or shelter["jacketsCommitted"] < qty_j:
                raise ConflictError(f"Shelter {shelter['shelterId']} committed inventory underflow.")

            point["availableBlankets"] += qty_b
            point["availableJackets"] += qty_j
            shelter["blanketsCommitted"] -= qty_b
            shelter["jacketsCommitted"] -= qty_j

            claim["status"] = next_claim_status
            claim["version"] = current_ver + 1
            claim["leaseExpiresAt"] = None
            claim["pendingReroute"] = None
            claim["reroutePrompt"] = None
            claim["ttlEpoch"] = cleanup_ttl_epoch
            if request_id is not None:
                claim["lastRequestId"] = request_id

            bundle["status"] = BundleStatus.AVAILABLE
            bundle["version"] = int(bundle["version"]) + 1
            bundle["claimedBy"] = None
            bundle["claimId"] = None
            bundle["leaseExpiresAt"] = None

            self._ledger.append(copy.deepcopy(ledger_entry))
            self._record_idempotency(idempotency_key, claim_id, claim)
            return copy.deepcopy(claim)

    def update_shelter_need(
        self,
        shelter_id: str,
        blankets_needed: int,
        jackets_needed: int,
        urgency: str,
        ledger_entry: dict[str, Any],
    ) -> dict[str, Any]:
        with self._lock:
            shelter = self._data["shelters"].get(shelter_id)
            if not shelter:
                raise NotFoundError(f"Shelter '{shelter_id}' not found")
            shelter["blanketsNeeded"] = blankets_needed
            shelter["jacketsNeeded"] = jackets_needed
            shelter["urgency"] = urgency
            shelter["version"] = int(shelter["version"]) + 1
            shelter["updatedAt"] = utc_now_iso()
            self._ledger.append(copy.deepcopy(ledger_entry))
            return copy.deepcopy(shelter)

    def save_claim_prompt(self, claim_id: str, prompt: dict[str, Any] | None) -> dict[str, Any] | None:
        with self._lock:
            claim = self._data["claims"].get(claim_id)
            if not claim or claim["status"] not in (ClaimStatus.CLAIMED, ClaimStatus.IN_TRANSIT):
                return None
            claim["pendingReroute"] = copy.deepcopy(prompt)
            claim["reroutePrompt"] = copy.deepcopy(prompt)
            claim["version"] = int(claim.get("version", 1)) + 1
            return copy.deepcopy(claim)

    def append_ledger(self, entry: dict[str, Any]) -> None:
        with self._lock:
            self._ledger.append(copy.deepcopy(entry))


class DynamoStore:
    """Production AWS DynamoDB store using Conditional Writes and TransactWriteItems."""

    TX_CONFLICT_MAX_ATTEMPTS = 5
    TX_CONFLICT_BACKOFF_MIN_S = 0.01
    TX_CONFLICT_BACKOFF_MAX_S = 0.06

    def __init__(
        self,
        sleep_fn: Callable[[float], None] | None = None,
        tx_max_attempts: int | None = None,
        tx_backoff_min_s: float | None = None,
        tx_backoff_max_s: float | None = None,
    ) -> None:
        import boto3
        from botocore.exceptions import ClientError

        self._client_error = ClientError
        self._sleep = sleep_fn or time.sleep
        self._tx_max_attempts = max(
            1,
            int(
                tx_max_attempts
                if tx_max_attempts is not None
                else os.environ.get("TX_CONFLICT_MAX_ATTEMPTS", self.TX_CONFLICT_MAX_ATTEMPTS)
            ),
        )
        self._tx_backoff_min_s = float(
            tx_backoff_min_s
            if tx_backoff_min_s is not None
            else (
                float(os.environ["TX_CONFLICT_BACKOFF_MIN_MS"]) / 1000.0
                if "TX_CONFLICT_BACKOFF_MIN_MS" in os.environ
                else self.TX_CONFLICT_BACKOFF_MIN_S
            )
        )
        self._tx_backoff_max_s = float(
            tx_backoff_max_s
            if tx_backoff_max_s is not None
            else (
                float(os.environ["TX_CONFLICT_BACKOFF_MAX_MS"]) / 1000.0
                if "TX_CONFLICT_BACKOFF_MAX_MS" in os.environ
                else self.TX_CONFLICT_BACKOFF_MAX_S
            )
        )
        self._ddb = boto3.resource("dynamodb")
        self._client = boto3.client("dynamodb")
        self._points_name = os.environ["COLLECTION_POINTS_TABLE"]
        self._bundles_name = os.environ["BUNDLES_TABLE"]
        self._shelters_name = os.environ["SHELTERS_TABLE"]
        self._claims_name = os.environ["CLAIMS_TABLE"]
        self._ledger_name = os.environ["LEDGER_TABLE"]
        self._idempotency_name = os.environ.get("IDEMPOTENCY_TABLE")

        self._points = self._ddb.Table(self._points_name)
        self._bundles = self._ddb.Table(self._bundles_name)
        self._shelters = self._ddb.Table(self._shelters_name)
        self._claims = self._ddb.Table(self._claims_name)
        self._ledger = self._ddb.Table(self._ledger_name)
        self._idempotency = self._ddb.Table(self._idempotency_name) if self._idempotency_name else None

    @staticmethod
    def _cancellation_codes(exc: Exception) -> list[str]:
        resp = getattr(exc, "response", None) or {}
        reasons = resp.get("CancellationReasons") or (resp.get("Error") or {}).get("CancellationReasons") or []
        return [str(r.get("Code", "")) for r in reasons if isinstance(r, dict) and r.get("Code")]

    def _run_tx_with_conflict_retry(
        self,
        tx_items: list[dict[str, Any]],
        *,
        conflict_message: str,
        idempotency_key: str | None = None,
        resource_id: str | None = None,
        max_attempts: int | None = None,
        backoff_min_s: float | None = None,
        backoff_max_s: float | None = None,
    ) -> tuple[str, dict[str, Any] | None]:
        """Run transact_write_items, retrying pure TransactionConflict with jittered backoff.

        Default: up to 5 total attempts with 10-60 ms jittered backoff between retries.
        Returns ("committed", None) on commit or ("replay", cached_result) on idempotent replay.
        Raises ContentionError (503) if pure TransactionConflict persists after all attempts.
        Raises ConflictError (409) on ConditionalCheckFailed or other cancellation reasons.
        """
        attempts = max(1, self._tx_max_attempts if max_attempts is None else int(max_attempts))
        min_s = self._tx_backoff_min_s if backoff_min_s is None else float(backoff_min_s)
        max_s = self._tx_backoff_max_s if backoff_max_s is None else float(backoff_max_s)

        for attempt in range(attempts):
            try:
                self._client.transact_write_items(TransactItems=tx_items)
                return ("committed", None)
            except self._client_error as exc:
                error_code = (exc.response.get("Error") or {}).get("Code")
                if error_code != "TransactionCanceledException":
                    raise

                if idempotency_key and resource_id:
                    replay = self._get_idempotency(idempotency_key, resource_id)
                    if replay is not None:
                        return ("replay", replay)

                codes = self._cancellation_codes(exc)
                has_conditional = "ConditionalCheckFailed" in codes
                has_tx_conflict = "TransactionConflict" in codes

                if has_tx_conflict and not has_conditional:
                    if attempt < attempts - 1:
                        self._sleep(random.uniform(min_s, max_s))
                        continue
                    raise ContentionError(
                        f"System is busy handling concurrent hub updates; please retry ({attempts} attempts exhausted).",
                        retry_after=1,
                    ) from exc

                raise ConflictError(conflict_message) from exc

        raise ConflictError(conflict_message)

    def _get_idempotency(self, idempotency_key: str | None, resource_id: str) -> dict[str, Any] | None:
        if not idempotency_key or self._idempotency is None:
            return None
        item = self._idempotency.get_item(Key={"requestId": idempotency_key}, ConsistentRead=True).get("Item")
        if not item:
            return None
        if item.get("resourceId") != resource_id:
            raise ValidationError(
                f"requestId was already used for a different resource ({item.get('resourceId')})."
            )
        return json.loads(item["resultJson"])

    def _build_idempotency_put(
        self,
        idempotency_key: str,
        action: str,
        resource_id: str,
        result: dict[str, Any],
        now_epoch: int,
    ) -> dict[str, Any] | None:
        if not idempotency_key or not self._idempotency_name:
            return None
        return {
            "Put": {
                "TableName": self._idempotency_name,
                "Item": self._serialize_item(
                    {
                        "requestId": idempotency_key,
                        "action": action,
                        "resourceId": resource_id,
                        "resultJson": json.dumps(result, default=str),
                        "ttlEpoch": int(now_epoch) + IDEMPOTENCY_TTL_SECONDS,
                    }
                ),
                "ConditionExpression": "attribute_not_exists(requestId)",
            }
        }

    @staticmethod
    def _from_ddb(val: Any) -> Any:
        from decimal import Decimal

        if isinstance(val, Decimal):
            return int(val) if val % 1 == 0 else float(val)
        if isinstance(val, list):
            return [DynamoStore._from_ddb(v) for v in val]
        if isinstance(val, dict):
            return {k: DynamoStore._from_ddb(v) for k, v in val.items()}
        return val

    @staticmethod
    def _normalize_claim(item: dict[str, Any]) -> dict[str, Any]:
        item.setdefault("version", 1)
        item.setdefault("pendingReroute", item.get("reroutePrompt"))
        item.setdefault("reroutePrompt", item.get("pendingReroute"))
        item.setdefault("leaseExpiresAt", None)
        item.setdefault("ttlEpoch", None)
        item.setdefault("hasSurplus", False)
        item.setdefault("surplusBlankets", 0)
        item.setdefault("surplusJackets", 0)
        return item

    @staticmethod
    def _normalize_bundle(item: dict[str, Any]) -> dict[str, Any]:
        item.setdefault("claimedBy", None)
        item.setdefault("claimId", None)
        item.setdefault("leaseExpiresAt", None)
        return item

    @staticmethod
    def _normalize_point(item: dict[str, Any]) -> dict[str, Any]:
        item.setdefault("inTransitBlankets", 0)
        item.setdefault("inTransitJackets", 0)
        item.setdefault("deliveredBlankets", 0)
        item.setdefault("deliveredJackets", 0)
        return item

    def _scan_all(self, table: Any, *, consistent_read: bool = True) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        kwargs: dict[str, Any] = {"ConsistentRead": consistent_read}
        while True:
            resp = table.scan(**kwargs)
            items.extend(self._from_ddb(i) for i in resp.get("Items", []))
            last_key = resp.get("LastEvaluatedKey")
            if not last_key:
                break
            kwargs["ExclusiveStartKey"] = last_key
        return items

    def snapshot(self) -> dict[str, list[dict[str, Any]]]:
        ledger = sorted(
            self._scan_all(self._ledger, consistent_read=True),
            key=lambda e: e.get("timestamp", ""),
            reverse=True,
        )[:60]
        return {
            "collectionPoints": [
                self._normalize_point(p) for p in self._scan_all(self._points, consistent_read=True)
            ],
            "bundles": [
                self._normalize_bundle(b) for b in self._scan_all(self._bundles, consistent_read=True)
            ],
            "shelters": self._scan_all(self._shelters, consistent_read=True),
            "claims": [
                self._normalize_claim(c) for c in self._scan_all(self._claims, consistent_read=True)
            ],
            "ledger": ledger,
        }

    def get_bundle(self, bundle_id: str) -> dict[str, Any]:
        item = self._bundles.get_item(Key={"bundleId": bundle_id}, ConsistentRead=True).get("Item")
        if not item:
            raise NotFoundError(f"Bundle '{bundle_id}' not found")
        return self._normalize_bundle(self._from_ddb(item))

    def get_shelter(self, shelter_id: str) -> dict[str, Any]:
        item = self._shelters.get_item(Key={"shelterId": shelter_id}, ConsistentRead=True).get("Item")
        if not item:
            raise NotFoundError(f"Shelter '{shelter_id}' not found")
        return self._from_ddb(item)

    def get_claim(self, claim_id: str) -> dict[str, Any]:
        item = self._claims.get_item(Key={"claimId": claim_id}, ConsistentRead=True).get("Item")
        if not item:
            raise NotFoundError(f"Claim '{claim_id}' not found")
        return self._normalize_claim(self._from_ddb(item))

    def get_point(self, point_id: str) -> dict[str, Any]:
        item = self._points.get_item(Key={"pointId": point_id}, ConsistentRead=True).get("Item")
        if not item:
            raise NotFoundError(f"CollectionPoint '{point_id}' not found")
        return self._normalize_point(self._from_ddb(item))

    def list_bundles(self) -> list[dict[str, Any]]:
        return [self._normalize_bundle(b) for b in self._scan_all(self._bundles)]

    def list_shelters(self) -> list[dict[str, Any]]:
        return self._scan_all(self._shelters)

    def list_claims(self) -> list[dict[str, Any]]:
        return [self._normalize_claim(c) for c in self._scan_all(self._claims)]

    @staticmethod
    def _to_ddb_value(val: Any) -> Any:
        from decimal import Decimal

        if isinstance(val, bool):
            return val
        if isinstance(val, float):
            return Decimal(str(val))
        if isinstance(val, list):
            return [DynamoStore._to_ddb_value(v) for v in val]
        if isinstance(val, dict):
            return {k: DynamoStore._to_ddb_value(v) for k, v in val.items() if v is not None}
        return val

    @staticmethod
    def _serialize_item(item: dict[str, Any]) -> dict[str, Any]:
        from boto3.dynamodb.types import TypeSerializer

        ser = TypeSerializer()
        cleaned = DynamoStore._to_ddb_value(item)
        return {k: ser.serialize(v) for k, v in cleaned.items() if v is not None}

    def create_bundle(self, bundle: dict[str, Any], ledger_entry: dict[str, Any]) -> dict[str, Any]:
        # Verify point exists so 404 is raised cleanly
        self.get_point(bundle["pointId"])
        self._run_tx_with_conflict_retry(
            [
                {
                    "Put": {
                        "TableName": self._bundles_name,
                        "Item": self._serialize_item(bundle),
                        "ConditionExpression": "attribute_not_exists(bundleId)",
                    }
                },
                {
                    "Update": {
                        "TableName": self._points_name,
                        "Key": {"pointId": {"S": bundle["pointId"]}},
                        "ConditionExpression": "attribute_exists(pointId)",
                        "UpdateExpression": "ADD availableBlankets :b, availableJackets :j",
                        "ExpressionAttributeValues": {
                            ":b": {"N": str(bundle["blankets"])},
                            ":j": {"N": str(bundle["jackets"])},
                        },
                    }
                },
                {
                    "Put": {
                        "TableName": self._ledger_name,
                        "Item": self._serialize_item(ledger_entry),
                    }
                },
            ],
            conflict_message=f"Could not create bundle {bundle['bundleId']} due to concurrent update.",
        )
        return bundle

    def tx_claim_bundle(
        self,
        bundle_id: str,
        volunteer_id: str,
        shelter_id: str,
        claim: dict[str, Any],
        ledger_entry: dict[str, Any],
        now_epoch: int,
        lease_expires_at: int,
        cleanup_ttl_epoch: int,
        expired_ledger_factory: Callable[[dict[str, Any]], dict[str, Any]],
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        replay = self._get_idempotency(idempotency_key, bundle_id)
        if replay is not None:
            return replay

        # Ensure shelter exists up front so missing shelter returns 404
        self.get_shelter(shelter_id)

        for attempt in range(2):
            bundle = self.get_bundle(bundle_id)
            is_available = bundle["status"] == BundleStatus.AVAILABLE
            lease_exp = bundle.get("leaseExpiresAt")
            is_expired_lease = (
                bundle["status"] == BundleStatus.CLAIMED
                and lease_exp is not None
                and int(lease_exp) < now_epoch
            )

            if not is_available and not is_expired_lease:
                raise ConflictError(
                    f"Bundle {bundle_id} is currently {bundle['status']} "
                    f"(claimed by {bundle.get('claimedBy') or 'another volunteer'})."
                )

            qty_b = int(bundle["blankets"])
            qty_j = int(bundle["jackets"])

            if is_expired_lease:
                old_claim_id = bundle.get("claimId")
                if not old_claim_id:
                    raise ConflictError(f"Bundle {bundle_id} has expired lease without claim reference.")
                old_claim = self.get_claim(old_claim_id)
                if old_claim["status"] != ClaimStatus.CLAIMED:
                    if attempt == 0:
                        continue
                    raise ConflictError(f"Bundle {bundle_id} lease state changed concurrently.")

                old_shelter_id = old_claim["targetShelterId"]
                old_ver = int(old_claim.get("version", 1))
                expired_ledger = expired_ledger_factory(old_claim)

                tx_items: list[dict[str, Any]] = [
                    {
                        "Update": {
                            "TableName": self._bundles_name,
                            "Key": {"bundleId": {"S": bundle_id}},
                            "ConditionExpression": "(#s = :avail OR (#s = :claimed AND leaseExpiresAt < :now)) AND claimId = :oldCid",
                            "UpdateExpression": (
                                "SET #s = :claimed, claimedBy = :vol, claimId = :cid, leaseExpiresAt = :exp "
                                "ADD #v :one"
                            ),
                            "ExpressionAttributeNames": {"#s": "status", "#v": "version"},
                            "ExpressionAttributeValues": {
                                ":avail": {"S": BundleStatus.AVAILABLE},
                                ":claimed": {"S": BundleStatus.CLAIMED},
                                ":now": {"N": str(now_epoch)},
                                ":oldCid": {"S": old_claim_id},
                                ":vol": {"S": volunteer_id},
                                ":cid": {"S": claim["claimId"]},
                                ":exp": {"N": str(lease_expires_at)},
                                ":one": {"N": "1"},
                            },
                        }
                    },
                    {
                        "Update": {
                            "TableName": self._claims_name,
                            "Key": {"claimId": {"S": old_claim_id}},
                            "ConditionExpression": "#s = :claimed AND #v = :oldVer",
                            "UpdateExpression": (
                                "SET #s = :expired, ttlEpoch = :ttl ADD #v :one "
                                "REMOVE leaseExpiresAt, pendingReroute, reroutePrompt"
                            ),
                            "ExpressionAttributeNames": {"#s": "status", "#v": "version"},
                            "ExpressionAttributeValues": {
                                ":claimed": {"S": ClaimStatus.CLAIMED},
                                ":oldVer": {"N": str(old_ver)},
                                ":expired": {"S": ClaimStatus.EXPIRED},
                                ":ttl": {"N": str(cleanup_ttl_epoch)},
                                ":one": {"N": "1"},
                            },
                        }
                    },
                    {
                        "ConditionCheck": {
                            "TableName": self._points_name,
                            "Key": {"pointId": {"S": bundle["pointId"]}},
                            "ConditionExpression": "reservedBlankets >= :b AND reservedJackets >= :j",
                            "ExpressionAttributeValues": {
                                ":b": {"N": str(qty_b)},
                                ":j": {"N": str(qty_j)},
                            },
                        }
                    },
                ]

                if old_shelter_id != shelter_id:
                    tx_items.append(
                        {
                            "Update": {
                                "TableName": self._shelters_name,
                                "Key": {"shelterId": {"S": old_shelter_id}},
                                "ConditionExpression": "blanketsCommitted >= :b AND jacketsCommitted >= :j",
                                "UpdateExpression": "ADD blanketsCommitted :negB, jacketsCommitted :negJ",
                                "ExpressionAttributeValues": {
                                    ":b": {"N": str(qty_b)},
                                    ":j": {"N": str(qty_j)},
                                    ":negB": {"N": str(-qty_b)},
                                    ":negJ": {"N": str(-qty_j)},
                                },
                            }
                        }
                    )
                    tx_items.append(
                        {
                            "Update": {
                                "TableName": self._shelters_name,
                                "Key": {"shelterId": {"S": shelter_id}},
                                "ConditionExpression": "attribute_exists(shelterId)",
                                "UpdateExpression": "ADD blanketsCommitted :b, jacketsCommitted :j",
                                "ExpressionAttributeValues": {
                                    ":b": {"N": str(qty_b)},
                                    ":j": {"N": str(qty_j)},
                                },
                            }
                        }
                    )
                else:
                    tx_items.append(
                        {
                            "ConditionCheck": {
                                "TableName": self._shelters_name,
                                "Key": {"shelterId": {"S": shelter_id}},
                                "ConditionExpression": "attribute_exists(shelterId)",
                            }
                        }
                    )

                tx_items.extend(
                    [
                        {
                            "Put": {
                                "TableName": self._claims_name,
                                "Item": self._serialize_item(claim),
                                "ConditionExpression": "attribute_not_exists(claimId)",
                            }
                        },
                        {
                            "Put": {
                                "TableName": self._ledger_name,
                                "Item": self._serialize_item(expired_ledger),
                            }
                        },
                        {
                            "Put": {
                                "TableName": self._ledger_name,
                                "Item": self._serialize_item(ledger_entry),
                            }
                        },
                    ]
                )
            else:
                tx_items = [
                    {
                        "Update": {
                            "TableName": self._bundles_name,
                            "Key": {"bundleId": {"S": bundle_id}},
                            "ConditionExpression": "#s = :avail",
                            "UpdateExpression": (
                                "SET #s = :claimed, claimedBy = :vol, claimId = :cid, leaseExpiresAt = :exp "
                                "ADD #v :one"
                            ),
                            "ExpressionAttributeNames": {"#s": "status", "#v": "version"},
                            "ExpressionAttributeValues": {
                                ":avail": {"S": BundleStatus.AVAILABLE},
                                ":claimed": {"S": BundleStatus.CLAIMED},
                                ":vol": {"S": volunteer_id},
                                ":cid": {"S": claim["claimId"]},
                                ":exp": {"N": str(lease_expires_at)},
                                ":one": {"N": "1"},
                            },
                        }
                    },
                    {
                        "Update": {
                            "TableName": self._points_name,
                            "Key": {"pointId": {"S": bundle["pointId"]}},
                            "ConditionExpression": "availableBlankets >= :b AND availableJackets >= :j",
                            "UpdateExpression": (
                                "ADD availableBlankets :negB, availableJackets :negJ, "
                                "reservedBlankets :b, reservedJackets :j"
                            ),
                            "ExpressionAttributeValues": {
                                ":negB": {"N": str(-qty_b)},
                                ":negJ": {"N": str(-qty_j)},
                                ":b": {"N": str(qty_b)},
                                ":j": {"N": str(qty_j)},
                            },
                        }
                    },
                    {
                        "Update": {
                            "TableName": self._shelters_name,
                            "Key": {"shelterId": {"S": shelter_id}},
                            "ConditionExpression": "attribute_exists(shelterId)",
                            "UpdateExpression": "ADD blanketsCommitted :b, jacketsCommitted :j",
                            "ExpressionAttributeValues": {
                                ":b": {"N": str(qty_b)},
                                ":j": {"N": str(qty_j)},
                            },
                        }
                    },
                    {
                        "Put": {
                            "TableName": self._claims_name,
                            "Item": self._serialize_item(claim),
                            "ConditionExpression": "attribute_not_exists(claimId)",
                        }
                    },
                    {
                        "Put": {
                            "TableName": self._ledger_name,
                            "Item": self._serialize_item(ledger_entry),
                        }
                    },
                ]

            normalized_claim = self._normalize_claim(copy.deepcopy(claim))
            idem_put = (
                self._build_idempotency_put(idempotency_key, "CLAIM", bundle_id, normalized_claim, now_epoch)
                if idempotency_key
                else None
            )
            if idem_put is not None:
                tx_items.append(idem_put)

            try:
                outcome, replay = self._run_tx_with_conflict_retry(
                    tx_items,
                    conflict_message=f"Bundle {bundle_id} was already claimed concurrently.",
                    idempotency_key=idempotency_key,
                    resource_id=bundle_id,
                )
                if outcome == "replay" and replay is not None:
                    return replay
                return normalized_claim
            except ConflictError:
                if attempt == 0:
                    latest = self.get_bundle(bundle_id)
                    latest_exp = latest.get("leaseExpiresAt")
                    still_claimable = latest["status"] == BundleStatus.AVAILABLE or (
                        latest["status"] == BundleStatus.CLAIMED
                        and latest_exp is not None
                        and int(latest_exp) < now_epoch
                    )
                    if still_claimable:
                        continue
                raise

        raise ConflictError(f"Bundle {bundle_id} was already claimed concurrently.")

    def tx_pickup_claim(
        self,
        claim_id: str,
        volunteer_id: str,
        ledger_entry: dict[str, Any],
        now_epoch: int,
        expected_version: int | None = None,
        idempotency_key: str | None = None,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        replay = self._get_idempotency(idempotency_key, claim_id)
        if replay is not None:
            return replay

        claim = self.get_claim(claim_id)
        if claim["status"] != ClaimStatus.CLAIMED:
            raise ConflictError(f"Claim {claim_id} cannot be picked up from status {claim['status']}.")
        if claim["volunteerId"] != volunteer_id:
            raise ConflictError(f"Claim {claim_id} belongs to {claim['volunteerId']}.")
        current_ver = int(claim.get("version", 1))
        if expected_version is not None and current_ver != expected_version:
            raise ConflictError(
                f"Stale claim version for {claim_id} (expected v{expected_version}, current v{current_ver})."
            )
        lease_exp = claim.get("leaseExpiresAt")
        if lease_exp is not None and int(lease_exp) < now_epoch:
            raise ConflictError(f"Claim {claim_id} pickup lease has expired.")

        bundle = self.get_bundle(claim["bundleId"])
        qty_b = int(claim["blankets"])
        qty_j = int(claim["jackets"])
        now_iso = utc_now_iso()

        cond = "#s = :claimed AND volunteerId = :vol AND #v = :ver"
        upd_set = "#s = :transit, pickedUpAt = :nowIso"
        vals: dict[str, Any] = {
            ":claimed": {"S": ClaimStatus.CLAIMED},
            ":vol": {"S": volunteer_id},
            ":ver": {"N": str(current_ver)},
            ":transit": {"S": ClaimStatus.IN_TRANSIT},
            ":nowIso": {"S": now_iso},
            ":one": {"N": "1"},
        }
        if request_id is not None:
            upd_set += ", lastRequestId = :reqId"
            vals[":reqId"] = {"S": request_id}
        if lease_exp is not None:
            cond += " AND leaseExpiresAt >= :now"
            vals[":now"] = {"N": str(now_epoch)}

        expected_claim = copy.deepcopy(claim)
        expected_claim["status"] = ClaimStatus.IN_TRANSIT
        expected_claim["version"] = current_ver + 1
        expected_claim["leaseExpiresAt"] = None
        expected_claim["pickedUpAt"] = now_iso
        if request_id is not None:
            expected_claim["lastRequestId"] = request_id

        tx_items: list[dict[str, Any]] = [
            {
                "Update": {
                    "TableName": self._claims_name,
                    "Key": {"claimId": {"S": claim_id}},
                    "ConditionExpression": cond,
                    "UpdateExpression": f"SET {upd_set} ADD #v :one REMOVE leaseExpiresAt",
                    "ExpressionAttributeNames": {"#s": "status", "#v": "version"},
                    "ExpressionAttributeValues": vals,
                }
            },
            {
                "Update": {
                    "TableName": self._bundles_name,
                    "Key": {"bundleId": {"S": claim["bundleId"]}},
                    "ConditionExpression": "#s = :claimed AND claimId = :cid",
                    "UpdateExpression": "SET #s = :transit ADD #v :one REMOVE leaseExpiresAt",
                    "ExpressionAttributeNames": {"#s": "status", "#v": "version"},
                    "ExpressionAttributeValues": {
                        ":claimed": {"S": BundleStatus.CLAIMED},
                        ":cid": {"S": claim_id},
                        ":transit": {"S": BundleStatus.IN_TRANSIT},
                        ":one": {"N": "1"},
                    },
                }
            },
            {
                "Update": {
                    "TableName": self._points_name,
                    "Key": {"pointId": {"S": bundle["pointId"]}},
                    "ConditionExpression": "reservedBlankets >= :b AND reservedJackets >= :j",
                    "UpdateExpression": (
                        "ADD reservedBlankets :negB, reservedJackets :negJ, "
                        "inTransitBlankets :b, inTransitJackets :j"
                    ),
                    "ExpressionAttributeValues": {
                        ":b": {"N": str(qty_b)},
                        ":j": {"N": str(qty_j)},
                        ":negB": {"N": str(-qty_b)},
                        ":negJ": {"N": str(-qty_j)},
                    },
                }
            },
            {
                "Put": {
                    "TableName": self._ledger_name,
                    "Item": self._serialize_item(ledger_entry),
                }
            },
        ]
        idem_put = (
            self._build_idempotency_put(idempotency_key, "PICKUP", claim_id, expected_claim, now_epoch)
            if idempotency_key
            else None
        )
        if idem_put is not None:
            tx_items.append(idem_put)

        outcome, replay = self._run_tx_with_conflict_retry(
            tx_items,
            conflict_message=f"Cannot pick up claim {claim_id} (state or version changed).",
            idempotency_key=idempotency_key,
            resource_id=claim_id,
        )
        if outcome == "replay" and replay is not None:
            return replay
        return self.get_claim(claim_id)

    def tx_deliver_claim(
        self,
        claim_id: str,
        volunteer_id: str,
        expected_version: int,
        ledger_entry: dict[str, Any],
        now_epoch: int,
        cleanup_ttl_epoch: int,
        idempotency_key: str | None = None,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        replay = self._get_idempotency(idempotency_key, claim_id)
        if replay is not None:
            return replay

        claim = self.get_claim(claim_id)
        if claim["status"] not in (ClaimStatus.CLAIMED, ClaimStatus.IN_TRANSIT):
            raise ConflictError(f"Claim {claim_id} cannot be delivered from status {claim['status']}.")
        if claim["volunteerId"] != volunteer_id:
            raise ConflictError(f"Claim {claim_id} belongs to {claim['volunteerId']}.")
        current_ver = int(claim.get("version", 1))
        if current_ver != expected_version:
            raise ConflictError(
                f"Stale claim version for {claim_id} (expected v{expected_version}, current v{current_ver}). Refresh and retry."
            )
        if claim["status"] == ClaimStatus.CLAIMED:
            lease_exp = claim.get("leaseExpiresAt")
            if lease_exp is not None and int(lease_exp) < now_epoch:
                raise ConflictError(f"Claim {claim_id} pickup lease has expired.")

        bundle = self.get_bundle(claim["bundleId"])
        qty_b = int(claim["blankets"])
        qty_j = int(claim["jackets"])
        now_iso = utc_now_iso()
        expected_status = claim["status"]

        claim_cond = "#s = :expectedStatus AND #v = :ver AND volunteerId = :vol"
        upd_set = "#s = :deliv, deliveredAt = :nowIso, ttlEpoch = :ttl"
        claim_vals: dict[str, Any] = {
            ":expectedStatus": {"S": expected_status},
            ":ver": {"N": str(expected_version)},
            ":vol": {"S": volunteer_id},
            ":deliv": {"S": ClaimStatus.DELIVERED},
            ":nowIso": {"S": now_iso},
            ":ttl": {"N": str(cleanup_ttl_epoch)},
            ":one": {"N": "1"},
        }
        if request_id is not None:
            upd_set += ", lastRequestId = :reqId"
            claim_vals[":reqId"] = {"S": request_id}
        if expected_status == ClaimStatus.CLAIMED and claim.get("leaseExpiresAt") is not None:
            claim_cond += " AND leaseExpiresAt >= :now"
            claim_vals[":now"] = {"N": str(now_epoch)}

        if expected_status == ClaimStatus.CLAIMED:
            point_cond = "reservedBlankets >= :b AND reservedJackets >= :j"
            point_upd = (
                "ADD reservedBlankets :negB, reservedJackets :negJ, "
                "deliveredBlankets :b, deliveredJackets :j"
            )
        else:
            point_cond = "inTransitBlankets >= :b AND inTransitJackets >= :j"
            point_upd = (
                "ADD inTransitBlankets :negB, inTransitJackets :negJ, "
                "deliveredBlankets :b, deliveredJackets :j"
            )

        expected_claim = copy.deepcopy(claim)
        expected_claim["status"] = ClaimStatus.DELIVERED
        expected_claim["version"] = current_ver + 1
        expected_claim["deliveredAt"] = now_iso
        expected_claim["leaseExpiresAt"] = None
        expected_claim["pendingReroute"] = None
        expected_claim["reroutePrompt"] = None
        expected_claim["ttlEpoch"] = cleanup_ttl_epoch
        if request_id is not None:
            expected_claim["lastRequestId"] = request_id

        tx_items: list[dict[str, Any]] = [
            {
                "Update": {
                    "TableName": self._claims_name,
                    "Key": {"claimId": {"S": claim_id}},
                    "ConditionExpression": claim_cond,
                    "UpdateExpression": (
                        f"SET {upd_set} ADD #v :one "
                        "REMOVE leaseExpiresAt, pendingReroute, reroutePrompt"
                    ),
                    "ExpressionAttributeNames": {"#s": "status", "#v": "version"},
                    "ExpressionAttributeValues": claim_vals,
                }
            },
            {
                "Update": {
                    "TableName": self._bundles_name,
                    "Key": {"bundleId": {"S": claim["bundleId"]}},
                    "ConditionExpression": "claimId = :cid",
                    "UpdateExpression": "SET #s = :deliv ADD #v :one REMOVE leaseExpiresAt",
                    "ExpressionAttributeNames": {"#s": "status", "#v": "version"},
                    "ExpressionAttributeValues": {
                        ":cid": {"S": claim_id},
                        ":deliv": {"S": BundleStatus.DELIVERED},
                        ":one": {"N": "1"},
                    },
                }
            },
            {
                "Update": {
                    "TableName": self._points_name,
                    "Key": {"pointId": {"S": bundle["pointId"]}},
                    "ConditionExpression": point_cond,
                    "UpdateExpression": point_upd,
                    "ExpressionAttributeValues": {
                        ":b": {"N": str(qty_b)},
                        ":j": {"N": str(qty_j)},
                        ":negB": {"N": str(-qty_b)},
                        ":negJ": {"N": str(-qty_j)},
                    },
                }
            },
            {
                "Update": {
                    "TableName": self._shelters_name,
                    "Key": {"shelterId": {"S": claim["targetShelterId"]}},
                    "ConditionExpression": "blanketsCommitted >= :b AND jacketsCommitted >= :j",
                    "UpdateExpression": (
                        "ADD blanketsCommitted :negB, jacketsCommitted :negJ, "
                        "blanketsDelivered :b, jacketsDelivered :j"
                    ),
                    "ExpressionAttributeValues": {
                        ":negB": {"N": str(-qty_b)},
                        ":negJ": {"N": str(-qty_j)},
                        ":b": {"N": str(qty_b)},
                        ":j": {"N": str(qty_j)},
                    },
                }
            },
            {
                "Put": {
                    "TableName": self._ledger_name,
                    "Item": self._serialize_item(ledger_entry),
                }
            },
        ]
        idem_put = (
            self._build_idempotency_put(idempotency_key, "DELIVER", claim_id, expected_claim, now_epoch)
            if idempotency_key
            else None
        )
        if idem_put is not None:
            tx_items.append(idem_put)

        outcome, replay = self._run_tx_with_conflict_retry(
            tx_items,
            conflict_message=f"Cannot deliver claim {claim_id} (stale version or state changed). Refresh and retry.",
            idempotency_key=idempotency_key,
            resource_id=claim_id,
        )
        if outcome == "replay" and replay is not None:
            return replay
        return self.get_claim(claim_id)

    def tx_reroute_claim(
        self,
        claim_id: str,
        new_shelter_id: str,
        volunteer_id: str,
        expected_version: int,
        ledger_entry: dict[str, Any],
        now_epoch: int,
        idempotency_key: str | None = None,
        request_id: str | None = None,
        has_surplus: bool = False,
        surplus_blankets: int = 0,
        surplus_jackets: int = 0,
    ) -> dict[str, Any]:
        replay = self._get_idempotency(idempotency_key, claim_id)
        if replay is not None:
            return replay

        claim = self.get_claim(claim_id)
        if claim["status"] not in (ClaimStatus.CLAIMED, ClaimStatus.IN_TRANSIT):
            raise ConflictError(f"Claim {claim_id} is {claim['status']} and cannot be rerouted.")
        if claim["volunteerId"] != volunteer_id:
            raise ConflictError(f"Claim {claim_id} belongs to {claim['volunteerId']}.")
        current_ver = int(claim.get("version", 1))
        if current_ver != expected_version:
            raise ConflictError(
                f"Stale claim version for {claim_id} (expected v{expected_version}, current v{current_ver}). Refresh and retry."
            )
        if claim["status"] == ClaimStatus.CLAIMED:
            lease_exp = claim.get("leaseExpiresAt")
            if lease_exp is not None and int(lease_exp) < now_epoch:
                raise ConflictError(f"Claim {claim_id} pickup lease has expired.")
        if claim["targetShelterId"] == new_shelter_id:
            raise ValidationError(f"Claim {claim_id} is already routed to {new_shelter_id}.")

        # Verify target shelter exists cleanly (404)
        self.get_shelter(new_shelter_id)

        qty_b = int(claim["blankets"])
        qty_j = int(claim["jackets"])
        expected_status = claim["status"]

        claim_cond = "#s = :expectedStatus AND #v = :ver AND volunteerId = :vol"
        upd_set = (
            "targetShelterId = :newS, previousShelterId = :oldS, "
            "hasSurplus = :hs, surplusBlankets = :sb, surplusJackets = :sj"
        )
        claim_vals: dict[str, Any] = {
            ":expectedStatus": {"S": expected_status},
            ":ver": {"N": str(expected_version)},
            ":vol": {"S": volunteer_id},
            ":newS": {"S": new_shelter_id},
            ":oldS": {"S": claim["targetShelterId"]},
            ":hs": {"BOOL": bool(has_surplus)},
            ":sb": {"N": str(int(surplus_blankets))},
            ":sj": {"N": str(int(surplus_jackets))},
            ":one": {"N": "1"},
        }
        if request_id is not None:
            upd_set += ", lastRequestId = :reqId"
            claim_vals[":reqId"] = {"S": request_id}
        if expected_status == ClaimStatus.CLAIMED and claim.get("leaseExpiresAt") is not None:
            claim_cond += " AND leaseExpiresAt >= :now"
            claim_vals[":now"] = {"N": str(now_epoch)}

        expected_claim = copy.deepcopy(claim)
        expected_claim["previousShelterId"] = claim["targetShelterId"]
        expected_claim["targetShelterId"] = new_shelter_id
        expected_claim["version"] = current_ver + 1
        expected_claim["pendingReroute"] = None
        expected_claim["reroutePrompt"] = None
        expected_claim["hasSurplus"] = bool(has_surplus)
        expected_claim["surplusBlankets"] = int(surplus_blankets)
        expected_claim["surplusJackets"] = int(surplus_jackets)
        if request_id is not None:
            expected_claim["lastRequestId"] = request_id

        tx_items: list[dict[str, Any]] = [
            {
                "Update": {
                    "TableName": self._claims_name,
                    "Key": {"claimId": {"S": claim_id}},
                    "ConditionExpression": claim_cond,
                    "UpdateExpression": (
                        f"SET {upd_set} ADD #v :one REMOVE pendingReroute, reroutePrompt"
                    ),
                    "ExpressionAttributeNames": {"#s": "status", "#v": "version"},
                    "ExpressionAttributeValues": claim_vals,
                }
            },
            {
                "Update": {
                    "TableName": self._bundles_name,
                    "Key": {"bundleId": {"S": claim["bundleId"]}},
                    "ConditionExpression": "claimId = :cid",
                    "UpdateExpression": "ADD #v :one",
                    "ExpressionAttributeNames": {"#v": "version"},
                    "ExpressionAttributeValues": {":cid": {"S": claim_id}, ":one": {"N": "1"}},
                }
            },
            {
                "Update": {
                    "TableName": self._shelters_name,
                    "Key": {"shelterId": {"S": claim["targetShelterId"]}},
                    "ConditionExpression": "blanketsCommitted >= :b AND jacketsCommitted >= :j",
                    "UpdateExpression": "ADD blanketsCommitted :negB, jacketsCommitted :negJ",
                    "ExpressionAttributeValues": {
                        ":b": {"N": str(qty_b)},
                        ":j": {"N": str(qty_j)},
                        ":negB": {"N": str(-qty_b)},
                        ":negJ": {"N": str(-qty_j)},
                    },
                }
            },
            {
                "Update": {
                    "TableName": self._shelters_name,
                    "Key": {"shelterId": {"S": new_shelter_id}},
                    "ConditionExpression": "attribute_exists(shelterId)",
                    "UpdateExpression": "ADD blanketsCommitted :b, jacketsCommitted :j",
                    "ExpressionAttributeValues": {
                        ":b": {"N": str(qty_b)},
                        ":j": {"N": str(qty_j)},
                    },
                }
            },
            {
                "Put": {
                    "TableName": self._ledger_name,
                    "Item": self._serialize_item(ledger_entry),
                }
            },
        ]
        idem_put = (
            self._build_idempotency_put(idempotency_key, "REROUTE", claim_id, expected_claim, now_epoch)
            if idempotency_key
            else None
        )
        if idem_put is not None:
            tx_items.append(idem_put)

        outcome, replay = self._run_tx_with_conflict_retry(
            tx_items,
            conflict_message=f"Cannot reroute claim {claim_id} (stale version or state changed). Refresh and retry.",
            idempotency_key=idempotency_key,
            resource_id=claim_id,
        )
        if outcome == "replay" and replay is not None:
            return replay
        return self.get_claim(claim_id)

    def tx_return_or_expire_claim(
        self,
        claim_id: str,
        next_claim_status: str,
        ledger_entry: dict[str, Any],
        cleanup_ttl_epoch: int,
        volunteer_id: str | None = None,
        expected_version: int | None = None,
        now_epoch: int | None = None,
        idempotency_key: str | None = None,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        replay = self._get_idempotency(idempotency_key, claim_id)
        if replay is not None:
            return replay

        claim = self.get_claim(claim_id)
        if next_claim_status == ClaimStatus.EXPIRED:
            if claim["status"] != ClaimStatus.CLAIMED:
                raise ConflictError(f"Claim {claim_id} cannot expire from status {claim['status']}.")
        elif claim["status"] not in (ClaimStatus.CLAIMED, ClaimStatus.IN_TRANSIT):
            raise ConflictError(f"Claim {claim_id} already finalized ({claim['status']}).")

        if volunteer_id is not None and claim["volunteerId"] != volunteer_id:
            raise ConflictError(f"Claim {claim_id} belongs to {claim['volunteerId']}.")
        current_ver = int(claim.get("version", 1))
        if expected_version is not None and current_ver != expected_version:
            raise ConflictError(
                f"Stale claim version for {claim_id} (expected v{expected_version}, current v{current_ver}). Refresh and retry."
            )

        bundle = self.get_bundle(claim["bundleId"])
        qty_b = int(claim["blankets"])
        qty_j = int(claim["jackets"])
        expected_status = claim["status"]

        claim_cond = "#s = :expectedStatus AND #v = :ver"
        upd_set = "#s = :next, ttlEpoch = :ttl"
        claim_vals: dict[str, Any] = {
            ":expectedStatus": {"S": expected_status},
            ":ver": {"N": str(current_ver)},
            ":next": {"S": next_claim_status},
            ":ttl": {"N": str(cleanup_ttl_epoch)},
            ":one": {"N": "1"},
        }
        if volunteer_id is not None:
            claim_cond += " AND volunteerId = :vol"
            claim_vals[":vol"] = {"S": volunteer_id}
        if request_id is not None:
            upd_set += ", lastRequestId = :reqId"
            claim_vals[":reqId"] = {"S": request_id}

        if expected_status == ClaimStatus.CLAIMED:
            point_cond = "reservedBlankets >= :b AND reservedJackets >= :j"
            point_upd = (
                "ADD reservedBlankets :negB, reservedJackets :negJ, "
                "availableBlankets :b, availableJackets :j"
            )
        else:
            point_cond = "inTransitBlankets >= :b AND inTransitJackets >= :j"
            point_upd = (
                "ADD inTransitBlankets :negB, inTransitJackets :negJ, "
                "availableBlankets :b, availableJackets :j"
            )

        expected_claim = copy.deepcopy(claim)
        expected_claim["status"] = next_claim_status
        expected_claim["version"] = current_ver + 1
        expected_claim["leaseExpiresAt"] = None
        expected_claim["pendingReroute"] = None
        expected_claim["reroutePrompt"] = None
        expected_claim["ttlEpoch"] = cleanup_ttl_epoch
        if request_id is not None:
            expected_claim["lastRequestId"] = request_id

        tx_items: list[dict[str, Any]] = [
            {
                "Update": {
                    "TableName": self._claims_name,
                    "Key": {"claimId": {"S": claim_id}},
                    "ConditionExpression": claim_cond,
                    "UpdateExpression": (
                        f"SET {upd_set} ADD #v :one "
                        "REMOVE leaseExpiresAt, pendingReroute, reroutePrompt"
                    ),
                    "ExpressionAttributeNames": {"#s": "status", "#v": "version"},
                    "ExpressionAttributeValues": claim_vals,
                }
            },
            {
                "Update": {
                    "TableName": self._bundles_name,
                    "Key": {"bundleId": {"S": claim["bundleId"]}},
                    "ConditionExpression": "claimId = :cid",
                    "UpdateExpression": (
                        "SET #s = :avail ADD #v :one REMOVE claimedBy, claimId, leaseExpiresAt"
                    ),
                    "ExpressionAttributeNames": {"#s": "status", "#v": "version"},
                    "ExpressionAttributeValues": {
                        ":cid": {"S": claim_id},
                        ":avail": {"S": BundleStatus.AVAILABLE},
                        ":one": {"N": "1"},
                    },
                }
            },
            {
                "Update": {
                    "TableName": self._points_name,
                    "Key": {"pointId": {"S": bundle["pointId"]}},
                    "ConditionExpression": point_cond,
                    "UpdateExpression": point_upd,
                    "ExpressionAttributeValues": {
                        ":negB": {"N": str(-qty_b)},
                        ":negJ": {"N": str(-qty_j)},
                        ":b": {"N": str(qty_b)},
                        ":j": {"N": str(qty_j)},
                    },
                }
            },
            {
                "Update": {
                    "TableName": self._shelters_name,
                    "Key": {"shelterId": {"S": claim["targetShelterId"]}},
                    "ConditionExpression": "blanketsCommitted >= :b AND jacketsCommitted >= :j",
                    "UpdateExpression": "ADD blanketsCommitted :negB, jacketsCommitted :negJ",
                    "ExpressionAttributeValues": {
                        ":b": {"N": str(qty_b)},
                        ":j": {"N": str(qty_j)},
                        ":negB": {"N": str(-qty_b)},
                        ":negJ": {"N": str(-qty_j)},
                    },
                }
            },
            {
                "Put": {
                    "TableName": self._ledger_name,
                    "Item": self._serialize_item(ledger_entry),
                }
            },
        ]
        idem_put = (
            self._build_idempotency_put(
                idempotency_key,
                "RETURN",
                claim_id,
                expected_claim,
                now_epoch if now_epoch is not None else int(time.time()),
            )
            if idempotency_key
            else None
        )
        if idem_put is not None:
            tx_items.append(idem_put)

        outcome, replay = self._run_tx_with_conflict_retry(
            tx_items,
            conflict_message=f"Claim {claim_id} could not be updated (stale version or already finalized).",
            idempotency_key=idempotency_key,
            resource_id=claim_id,
        )
        if outcome == "replay" and replay is not None:
            return replay
        return self.get_claim(claim_id)

    def update_shelter_need(
        self,
        shelter_id: str,
        blankets_needed: int,
        jackets_needed: int,
        urgency: str,
        ledger_entry: dict[str, Any],
    ) -> dict[str, Any]:
        # Verify shelter exists up front for 404
        self.get_shelter(shelter_id)
        self._run_tx_with_conflict_retry(
            [
                {
                    "Update": {
                        "TableName": self._shelters_name,
                        "Key": {"shelterId": {"S": shelter_id}},
                        "ConditionExpression": "attribute_exists(shelterId)",
                        "UpdateExpression": (
                            "SET blanketsNeeded = :b, jacketsNeeded = :j, urgency = :u, updatedAt = :now ADD #v :one"
                        ),
                        "ExpressionAttributeNames": {"#v": "version"},
                        "ExpressionAttributeValues": {
                            ":b": {"N": str(blankets_needed)},
                            ":j": {"N": str(jackets_needed)},
                            ":u": {"S": urgency},
                            ":now": {"S": utc_now_iso()},
                            ":one": {"N": "1"},
                        },
                    }
                },
                {
                    "Put": {
                        "TableName": self._ledger_name,
                        "Item": self._serialize_item(ledger_entry),
                    }
                },
            ],
            conflict_message=f"Could not update shelter {shelter_id} due to concurrent transaction.",
        )
        return self.get_shelter(shelter_id)

    def save_claim_prompt(self, claim_id: str, prompt: dict[str, Any] | None) -> dict[str, Any] | None:
        from decimal import Decimal

        def _to_ddb_num(obj: Any) -> Any:
            if isinstance(obj, float):
                return Decimal(str(obj))
            if isinstance(obj, list):
                return [_to_ddb_num(v) for v in obj]
            if isinstance(obj, dict):
                return {k: _to_ddb_num(v) for k, v in obj.items() if v is not None}
            return obj

        try:
            if prompt is None:
                resp = self._claims.update_item(
                    Key={"claimId": claim_id},
                    ConditionExpression="#s = :claimed OR #s = :transit",
                    UpdateExpression="ADD #v :one REMOVE pendingReroute, reroutePrompt",
                    ExpressionAttributeNames={"#s": "status", "#v": "version"},
                    ExpressionAttributeValues={
                        ":claimed": ClaimStatus.CLAIMED,
                        ":transit": ClaimStatus.IN_TRANSIT,
                        ":one": 1,
                    },
                    ReturnValues="ALL_NEW",
                )
            else:
                ddb_prompt = _to_ddb_num(prompt)
                resp = self._claims.update_item(
                    Key={"claimId": claim_id},
                    ConditionExpression="#s = :claimed OR #s = :transit",
                    UpdateExpression="SET pendingReroute = :p, reroutePrompt = :p ADD #v :one",
                    ExpressionAttributeNames={"#s": "status", "#v": "version"},
                    ExpressionAttributeValues={
                        ":claimed": ClaimStatus.CLAIMED,
                        ":transit": ClaimStatus.IN_TRANSIT,
                        ":p": ddb_prompt,
                        ":one": 1,
                    },
                    ReturnValues="ALL_NEW",
                )
            return self._normalize_claim(self._from_ddb(resp["Attributes"]))
        except self._client_error as exc:
            if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
                return None
            raise

    def append_ledger(self, entry: dict[str, Any]) -> None:
        self._ledger.put_item(Item=self._to_ddb_value(entry))

    def reset_seed(self) -> None:
        seed = build_seed_data()
        tables_to_clear: list[tuple[Any, str]] = [
            (self._claims, "claimId"),
            (self._bundles, "bundleId"),
            (self._ledger, "entryId"),
        ]
        if self._idempotency is not None:
            tables_to_clear.append((self._idempotency, "requestId"))
        for table, key_name in tables_to_clear:
            for item in self._scan_all(table):
                table.delete_item(Key={key_name: item[key_name]})
        for table, items in [
            (self._points, seed["collection_points"]),
            (self._bundles, seed["bundles"]),
            (self._shelters, seed["shelters"]),
            (self._ledger, seed["ledger"]),
        ]:
            for item in items:
                table.put_item(Item=self._to_ddb_value(item))


def new_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:6].upper()}"


def default_ttl_epoch(seconds: int = 1200, now_epoch: int | None = None) -> int:
    base = int(time.time()) if now_epoch is None else int(now_epoch)
    return base + seconds
