"""Blanket Run business service shared across AWS Lambda and local FastAPI."""

from __future__ import annotations

import time
from typing import Any, Callable

from .models import (
    URGENCY_WEIGHT,
    BundleStatus,
    ClaimStatus,
    ConflictError,
    LedgerEvent,
    Urgency,
    ValidationError,
    haversine_km,
    parse_donation_pile,
    shelter_remaining_need,
    utc_now_iso,
)
from .store import CLEANUP_TTL_SECONDS, Store, new_id


class BlanketRunService:
    def __init__(
        self,
        store: Store,
        broadcaster: Callable[[dict[str, Any]], None] | None = None,
        clock: Callable[[], int] | None = None,
    ) -> None:
        self.store = store
        self._broadcast = broadcaster or (lambda _msg: None)
        self._clock = clock or (lambda: int(time.time()))

    def _now_epoch(self) -> int:
        return int(self._clock())

    def _emit_state(self, event_name: str, payload: dict[str, Any] | None = None) -> None:
        self._broadcast(
            {
                "type": event_name,
                "payload": payload or {},
                "state": self.store.snapshot(),
            }
        )

    def get_state(self) -> dict[str, Any]:
        snap = self.store.snapshot()
        snap["serverTimeEpoch"] = self._now_epoch()
        return snap

    def create_bundle_from_pile(self, point_id: str, raw_notes: str, label: str | None = None) -> dict[str, Any]:
        parsed = parse_donation_pile(raw_notes)
        bundle_id = new_id("B")
        bundle = {
            "bundleId": bundle_id,
            "pointId": point_id,
            "label": (label or "").strip() or f"Sorted Intake #{bundle_id.split('-')[1]}",
            "blankets": parsed.blankets,
            "jackets": parsed.jackets,
            "status": BundleStatus.AVAILABLE,
            "version": 1,
            "claimedBy": None,
            "claimId": None,
            "leaseExpiresAt": None,
            "createdAt": utc_now_iso(),
            "notes": parsed.summary,
        }
        ledger = {
            "entryId": new_id("LED"),
            "eventType": LedgerEvent.PILE_SORTED,
            "timestamp": utc_now_iso(),
            "actor": "intake-coordinator",
            "summary": f"Sorted pile at {point_id} into {bundle_id} ({parsed.summary}).",
            "details": {"bundleId": bundle_id, "pointId": point_id, "damagedExcluded": parsed.damaged_excluded},
        }
        created = self.store.create_bundle(bundle, ledger)
        self._emit_state("BUNDLE_CREATED", {"bundle": created})
        return created

    def _is_bundle_claimable(self, bundle: dict[str, Any], now_epoch: int) -> bool:
        if bundle["status"] == BundleStatus.AVAILABLE:
            return True
        lease_exp = bundle.get("leaseExpiresAt")
        return (
            bundle["status"] == BundleStatus.CLAIMED
            and lease_exp is not None
            and int(lease_exp) < now_epoch
        )

    def _suggest_alternatives(
        self,
        failed_bundle: dict[str, Any],
        target_shelter_id: str,
        now_epoch: int,
    ) -> list[dict[str, Any]]:
        points = {p["pointId"]: p for p in self.store.snapshot()["collectionPoints"]}
        origin = points.get(failed_bundle["pointId"])
        shelter = self.store.get_shelter(target_shelter_id)
        candidates = []
        for b in self.store.list_bundles():
            if b["bundleId"] == failed_bundle["bundleId"] or not self._is_bundle_claimable(b, now_epoch):
                continue
            pt = points.get(b["pointId"])
            dist_from_shelter = haversine_km(pt["lat"], pt["lng"], shelter["lat"], shelter["lng"]) if pt else 99.0
            dist_from_orig = haversine_km(pt["lat"], pt["lng"], origin["lat"], origin["lng"]) if (pt and origin) else 99.0
            candidates.append(
                {
                    "bundleId": b["bundleId"],
                    "label": b["label"],
                    "pointId": b["pointId"],
                    "pointName": pt["name"] if pt else b["pointId"],
                    "blankets": b["blankets"],
                    "jackets": b["jackets"],
                    "version": b["version"],
                    "distanceKm": dist_from_shelter,
                    "sortScore": dist_from_orig + dist_from_shelter,
                }
            )
        candidates.sort(key=lambda x: x["sortScore"])
        return candidates[:3]

    def claim_bundle(
        self,
        bundle_id: str,
        volunteer_id: str,
        shelter_id: str,
        expected_version: int | None = None,  # Ignored: claims guard on status/lease only
        lease_seconds: int = 1200,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        del expected_version
        if not volunteer_id.strip():
            raise ValidationError("volunteerId is required")
        if lease_seconds <= 0:
            raise ValidationError("leaseSeconds must be positive")

        req_id = (request_id or "").strip() or None
        idem_key = f"CLAIM:{req_id}" if req_id else None

        now_epoch = self._now_epoch()
        lease_expires_at = now_epoch + int(lease_seconds)
        cleanup_ttl_epoch = now_epoch + CLEANUP_TTL_SECONDS

        bundle = self.store.get_bundle(bundle_id)
        shelter = self.store.get_shelter(shelter_id)
        rem_b, rem_j = shelter_remaining_need(shelter)
        bundle_b = int(bundle["blankets"])
        bundle_j = int(bundle["jackets"])
        surplus_b = max(0, bundle_b - rem_b)
        surplus_j = max(0, bundle_j - rem_j)
        has_surplus = surplus_b > 0 or surplus_j > 0

        pending_reroute = None
        if has_surplus:
            candidates = self._rank_reroute_shelters(
                shelter,
                {"blankets": bundle_b, "jackets": bundle_j},
                self.store.list_shelters(),
            )
            best = candidates[0] if candidates else None
            pending_reroute = {
                "type": "CLAIM_SURPLUS",
                "reason": (
                    f"Whole-bundle claim ({bundle_b}B/{bundle_j}J) exceeds {shelter['name']}'s remaining need "
                    f"({rem_b}B/{rem_j}J) by {surplus_b}B/{surplus_j}J surplus. "
                    "Accept reroute to a higher-need shelter or return to hub."
                ),
                "excessBlankets": surplus_b,
                "excessJackets": surplus_j,
                "suggestedShelter": best,
                "createdAt": utc_now_iso(),
            }

        claim = {
            "claimId": new_id("CLM"),
            "bundleId": bundle_id,
            "pointId": bundle["pointId"],
            "volunteerId": volunteer_id,
            "targetShelterId": shelter_id,
            "blankets": bundle_b,
            "jackets": bundle_j,
            "status": ClaimStatus.CLAIMED,
            "version": 1,
            "requestId": req_id,
            "lastRequestId": req_id,
            "leaseExpiresAt": lease_expires_at,
            "ttlEpoch": None,
            "hasSurplus": has_surplus,
            "surplusBlankets": surplus_b,
            "surplusJackets": surplus_j,
            "createdAt": utc_now_iso(),
            "pendingReroute": pending_reroute,
            "reroutePrompt": pending_reroute,
        }
        ledger = {
            "entryId": new_id("LED"),
            "eventType": LedgerEvent.CLAIM,
            "timestamp": utc_now_iso(),
            "actor": volunteer_id,
            "summary": (
                f"{volunteer_id} claimed {bundle_id} ({bundle['blankets']}B/{bundle['jackets']}J) "
                f"for {shelter_id} (lease {lease_seconds}s)."
            ),
            "details": {
                "bundleId": bundle_id,
                "claimId": claim["claimId"],
                "shelterId": shelter_id,
                "leaseExpiresAt": lease_expires_at,
                "requestId": req_id,
            },
        }

        def _make_expired_ledger(old_claim: dict[str, Any]) -> dict[str, Any]:
            return {
                "entryId": new_id("LED"),
                "eventType": LedgerEvent.LEASE_EXPIRED,
                "timestamp": utc_now_iso(),
                "actor": "lazy-lease-reaper",
                "summary": (
                    f"Lazy lease expiry reclaimed {old_claim['claimId']} on {bundle_id} "
                    f"(held by {old_claim['volunteerId']}) for {volunteer_id}."
                ),
                "details": {
                    "expiredClaimId": old_claim["claimId"],
                    "bundleId": bundle_id,
                    "previousVolunteerId": old_claim["volunteerId"],
                    "previousShelterId": old_claim["targetShelterId"],
                },
            }

        try:
            created = self.store.tx_claim_bundle(
                bundle_id=bundle_id,
                volunteer_id=volunteer_id,
                shelter_id=shelter_id,
                claim=claim,
                ledger_entry=ledger,
                now_epoch=now_epoch,
                lease_expires_at=lease_expires_at,
                cleanup_ttl_epoch=cleanup_ttl_epoch,
                expired_ledger_factory=_make_expired_ledger,
                idempotency_key=idem_key,
            )
            self._emit_state(LedgerEvent.CLAIM, {"claim": created})
            return created
        except ConflictError as exc:
            latest = self.store.get_bundle(bundle_id)
            alts = self._suggest_alternatives(latest, shelter_id, now_epoch)
            self.store.append_ledger(
                {
                    "entryId": new_id("LED"),
                    "eventType": LedgerEvent.CONFLICT_BLOCKED,
                    "timestamp": utc_now_iso(),
                    "actor": volunteer_id,
                    "summary": (
                        f"Prevented double-claim on {bundle_id} by {volunteer_id} "
                        f"(already claimed by {latest.get('claimedBy')})."
                    ),
                    "details": {"bundleId": bundle_id, "alternativesCount": len(alts)},
                }
            )
            self._emit_state(LedgerEvent.CONFLICT_BLOCKED, {"bundleId": bundle_id, "volunteerId": volunteer_id})
            raise ConflictError(exc.message, alternatives=alts) from exc

    def pickup_claim(
        self,
        claim_id: str,
        volunteer_id: str,
        expected_version: int | None = None,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        req_id = (request_id or "").strip() or None
        idem_key = f"PICKUP:{claim_id}:{req_id}" if req_id else None
        now_epoch = self._now_epoch()
        ledger = {
            "entryId": new_id("LED"),
            "eventType": LedgerEvent.PICKUP_CONFIRMED,
            "timestamp": utc_now_iso(),
            "actor": volunteer_id,
            "summary": f"{volunteer_id} confirmed pickup for {claim_id} (now IN_TRANSIT).",
            "details": {"claimId": claim_id, "requestId": req_id},
        }
        claim = self.store.tx_pickup_claim(
            claim_id=claim_id,
            volunteer_id=volunteer_id,
            ledger_entry=ledger,
            now_epoch=now_epoch,
            expected_version=expected_version,
            idempotency_key=idem_key,
            request_id=req_id,
        )
        self._emit_state(LedgerEvent.PICKUP_CONFIRMED, {"claim": claim})
        return claim

    def deliver_claim(
        self,
        claim_id: str,
        volunteer_id: str,
        expected_version: int | None = None,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        if expected_version is None:
            raise ValidationError("version (expectedVersion) is required when marking a claim DELIVERED.")
        req_id = (request_id or "").strip() or None
        idem_key = f"DELIVER:{claim_id}:{req_id}" if req_id else None
        now_epoch = self._now_epoch()
        cleanup_ttl_epoch = now_epoch + CLEANUP_TTL_SECONDS
        ledger = {
            "entryId": new_id("LED"),
            "eventType": LedgerEvent.DELIVERED,
            "timestamp": utc_now_iso(),
            "actor": volunteer_id,
            "summary": f"{volunteer_id} delivered {claim_id} — stock & shelter fulfillment updated.",
            "details": {"claimId": claim_id, "requestId": req_id},
        }
        claim = self.store.tx_deliver_claim(
            claim_id=claim_id,
            volunteer_id=volunteer_id,
            expected_version=int(expected_version),
            ledger_entry=ledger,
            now_epoch=now_epoch,
            cleanup_ttl_epoch=cleanup_ttl_epoch,
            idempotency_key=idem_key,
            request_id=req_id,
        )
        self._emit_state(LedgerEvent.DELIVERED, {"claim": claim})
        return claim

    def reroute_claim(
        self,
        claim_id: str,
        new_shelter_id: str,
        volunteer_id: str,
        expected_version: int | None = None,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        if expected_version is None:
            raise ValidationError("version (expectedVersion) is required when rerouting a claim.")
        req_id = (request_id or "").strip() or None
        idem_key = f"REROUTE:{claim_id}:{req_id}" if req_id else None
        now_epoch = self._now_epoch()

        existing_claim = self.store.get_claim(claim_id)
        new_shelter = self.store.get_shelter(new_shelter_id)
        rem_b, rem_j = shelter_remaining_need(new_shelter)
        surplus_b = max(0, int(existing_claim["blankets"]) - rem_b)
        surplus_j = max(0, int(existing_claim["jackets"]) - rem_j)
        has_surplus = surplus_b > 0 or surplus_j > 0

        ledger = {
            "entryId": new_id("LED"),
            "eventType": LedgerEvent.MIDROUTE_REROUTE,
            "timestamp": utc_now_iso(),
            "actor": volunteer_id,
            "summary": f"{volunteer_id} accepted mid-route reroute of {claim_id} to {new_shelter_id}.",
            "details": {"claimId": claim_id, "newShelterId": new_shelter_id, "requestId": req_id},
        }
        claim = self.store.tx_reroute_claim(
            claim_id=claim_id,
            new_shelter_id=new_shelter_id,
            volunteer_id=volunteer_id,
            expected_version=int(expected_version),
            ledger_entry=ledger,
            now_epoch=now_epoch,
            idempotency_key=idem_key,
            request_id=req_id,
            has_surplus=has_surplus,
            surplus_blankets=surplus_b,
            surplus_jackets=surplus_j,
        )
        self._emit_state(LedgerEvent.MIDROUTE_REROUTE, {"claim": claim})
        return claim

    def return_claim(
        self,
        claim_id: str,
        volunteer_id: str,
        expected_version: int | None = None,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        if expected_version is None:
            raise ValidationError("version (expectedVersion) is required when returning a claim to hub.")
        req_id = (request_id or "").strip() or None
        idem_key = f"RETURN:{claim_id}:{req_id}" if req_id else None
        claim = self.store.get_claim(claim_id)
        if claim["volunteerId"] != volunteer_id:
            raise ConflictError(f"Claim {claim_id} belongs to {claim['volunteerId']}.")
        now_epoch = self._now_epoch()
        cleanup_ttl_epoch = now_epoch + CLEANUP_TTL_SECONDS
        ledger = {
            "entryId": new_id("LED"),
            "eventType": LedgerEvent.RETURN_TO_HUB,
            "timestamp": utc_now_iso(),
            "actor": volunteer_id,
            "summary": f"{volunteer_id} returned {claim_id} ({claim['bundleId']}) to collection hub.",
            "details": {"claimId": claim_id, "bundleId": claim["bundleId"], "requestId": req_id},
        }
        returned = self.store.tx_return_or_expire_claim(
            claim_id=claim_id,
            next_claim_status=ClaimStatus.RETURNED,
            ledger_entry=ledger,
            cleanup_ttl_epoch=cleanup_ttl_epoch,
            volunteer_id=volunteer_id,
            expected_version=int(expected_version),
            now_epoch=now_epoch,
            idempotency_key=idem_key,
            request_id=req_id,
        )
        self._emit_state(LedgerEvent.RETURN_TO_HUB, {"claim": returned})
        return returned

    def expire_claim_lease(self, claim_id: str) -> dict[str, Any]:
        claim = self.store.get_claim(claim_id)
        now_epoch = self._now_epoch()
        cleanup_ttl_epoch = now_epoch + CLEANUP_TTL_SECONDS
        ledger = {
            "entryId": new_id("LED"),
            "eventType": LedgerEvent.LEASE_EXPIRED,
            "timestamp": utc_now_iso(),
            "actor": "lease-reaper",
            "summary": f"Pickup lease expired for {claim_id}; released {claim['bundleId']} back to AVAILABLE.",
            "details": {"claimId": claim_id, "bundleId": claim["bundleId"]},
        }
        expired = self.store.tx_return_or_expire_claim(
            claim_id=claim_id,
            next_claim_status=ClaimStatus.EXPIRED,
            ledger_entry=ledger,
            cleanup_ttl_epoch=cleanup_ttl_epoch,
        )
        self._emit_state(LedgerEvent.LEASE_EXPIRED, {"claim": expired})
        return expired

    def update_shelter_need(
        self,
        shelter_id: str,
        blankets_needed: int,
        jackets_needed: int,
        urgency: str,
    ) -> dict[str, Any]:
        if blankets_needed < 0 or jackets_needed < 0:
            raise ValidationError("Needs cannot be negative")
        if urgency not in URGENCY_WEIGHT:
            raise ValidationError(f"Invalid urgency: {urgency}")

        ledger = {
            "entryId": new_id("LED"),
            "eventType": LedgerEvent.SHELTER_NEED_UPDATED,
            "timestamp": utc_now_iso(),
            "actor": shelter_id,
            "summary": f"{shelter_id} updated need to {blankets_needed}B / {jackets_needed}J (urgency={urgency}).",
            "details": {"shelterId": shelter_id, "blanketsNeeded": blankets_needed, "jacketsNeeded": jackets_needed},
        }
        updated = self.store.update_shelter_need(shelter_id, blankets_needed, jackets_needed, urgency, ledger)
        reroute_alerts = self.reconcile_shelter_change(shelter_id)
        self._emit_state(LedgerEvent.SHELTER_NEED_UPDATED, {"shelter": updated, "rerouteAlerts": reroute_alerts})
        return {"shelter": updated, "rerouteAlerts": reroute_alerts}

    @staticmethod
    def _prompt_equivalent(existing: dict[str, Any] | None, new_prompt: dict[str, Any]) -> bool:
        if not existing:
            return False
        old_s = (existing.get("suggestedShelter") or {}).get("shelterId")
        new_s = (new_prompt.get("suggestedShelter") or {}).get("shelterId")
        return (
            existing.get("type") == new_prompt.get("type")
            and old_s == new_s
            and int(existing.get("excessBlankets", 0)) == int(new_prompt.get("excessBlankets", 0))
            and int(existing.get("excessJackets", 0)) == int(new_prompt.get("excessJackets", 0))
        )

    def reconcile_shelter_change(self, shelter_id: str) -> list[dict[str, Any]]:
        """Detect over-committed active claims or urgent spikes after a shelter need change."""
        shelter = self.store.get_shelter(shelter_id)
        shelters = self.store.list_shelters()
        shelter_map = {s["shelterId"]: s for s in shelters}
        all_claims = self.store.list_claims()
        now_epoch = self._now_epoch()

        def _is_active_unexpired(c: dict[str, Any]) -> bool:
            if c["status"] == ClaimStatus.IN_TRANSIT:
                return True
            if c["status"] == ClaimStatus.CLAIMED:
                exp = c.get("leaseExpiresAt")
                return exp is None or int(exp) >= now_epoch
            return False

        alerts: list[dict[str, Any]] = []

        # 1. Check if this shelter now has excess committed cargo (need dropped)
        allowed_b = max(0, int(shelter["blanketsNeeded"]) - int(shelter["blanketsDelivered"]))
        allowed_j = max(0, int(shelter["jacketsNeeded"]) - int(shelter["jacketsDelivered"]))
        excess_b = int(shelter["blanketsCommitted"]) - allowed_b
        excess_j = int(shelter["jacketsCommitted"]) - allowed_j

        targeting_claims = [
            c for c in all_claims if c["targetShelterId"] == shelter_id and _is_active_unexpired(c)
        ]
        targeting_claims.sort(key=lambda c: c.get("createdAt", ""), reverse=True)

        if excess_b > 0 or excess_j > 0:
            rem_excess_b = max(0, excess_b)
            rem_excess_j = max(0, excess_j)
            for claim in targeting_claims:
                if rem_excess_b <= 0 and rem_excess_j <= 0:
                    break
                candidates = self._rank_reroute_shelters(shelter, claim, shelters)
                best = candidates[0] if candidates else None
                prompt = {
                    "type": "SHELTER_NEED_CHANGED",
                    "reason": (
                        f"{shelter['name']} reduced its need ({shelter['blanketsNeeded']}B/{shelter['jacketsNeeded']}J). "
                        f"Your shipment ({claim['blankets']}B/{claim['jackets']}J) now exceeds unmet demand."
                    ),
                    "excessBlankets": rem_excess_b,
                    "excessJackets": rem_excess_j,
                    "suggestedShelter": best,
                    "createdAt": utc_now_iso(),
                }
                if not self._prompt_equivalent(claim.get("pendingReroute"), prompt):
                    updated_claim = self.store.save_claim_prompt(claim["claimId"], prompt)
                    if updated_claim:
                        alerts.append(
                            {
                                "claimId": claim["claimId"],
                                "claimVersion": updated_claim["version"],
                                "volunteerId": claim["volunteerId"],
                                "prompt": prompt,
                            }
                        )
                rem_excess_b -= int(claim["blankets"])
                rem_excess_j -= int(claim["jackets"])
        else:
            # Need increased enough to absorb committed cargo -> clear stale need-drop prompts
            for claim in targeting_claims:
                existing_prompt = claim.get("pendingReroute")
                if existing_prompt and existing_prompt.get("type") == "SHELTER_NEED_CHANGED":
                    self.store.save_claim_prompt(claim["claimId"], None)

        # 2. Check if this shelter escalated to CRITICAL/HIGH urgency with unmet demand
        unmet_b, unmet_j = shelter_remaining_need(shelter)
        urgent_weight = URGENCY_WEIGHT.get(shelter["urgency"], 1)
        if (unmet_b > 0 or unmet_j > 0) and urgent_weight >= URGENCY_WEIGHT[Urgency.HIGH]:
            other_active = [
                c for c in all_claims if c["targetShelterId"] != shelter_id and _is_active_unexpired(c)
            ]
            other_active.sort(key=lambda c: (not bool(c.get("hasSurplus")), c.get("createdAt", "")), reverse=False)
            rem_unmet_b = unmet_b
            rem_unmet_j = unmet_j
            for claim in other_active:
                if rem_unmet_b <= 0 and rem_unmet_j <= 0:
                    break
                current_target = shelter_map.get(claim["targetShelterId"])
                if not current_target:
                    continue
                target_weight = URGENCY_WEIGHT.get(current_target["urgency"], 1)
                is_lower_urgency = target_weight < urgent_weight
                is_surplus_claim = bool(claim.get("hasSurplus"))
                if not is_lower_urgency and not is_surplus_claim:
                    continue
                useful = (int(claim["blankets"]) > 0 and rem_unmet_b > 0) or (
                    int(claim["jackets"]) > 0 and rem_unmet_j > 0
                )
                if not useful:
                    continue
                dist = haversine_km(current_target["lat"], current_target["lng"], shelter["lat"], shelter["lng"])
                suggested = {
                    "shelterId": shelter["shelterId"],
                    "name": shelter["name"],
                    "neighborhood": shelter["neighborhood"],
                    "urgency": shelter["urgency"],
                    "unmetBlankets": unmet_b,
                    "unmetJackets": unmet_j,
                    "distanceKm": dist,
                }
                prompt = {
                    "type": "URGENT_SHELTER_SPIKE",
                    "reason": (
                        f"{shelter['name']} escalated to {shelter['urgency']} urgency "
                        f"(unmet {unmet_b}B/{unmet_j}J). Consider rerouting from {current_target['name']}."
                    ),
                    "excessBlankets": int(claim.get("surplusBlankets", 0)),
                    "excessJackets": int(claim.get("surplusJackets", 0)),
                    "suggestedShelter": suggested,
                    "createdAt": utc_now_iso(),
                }
                if not self._prompt_equivalent(claim.get("pendingReroute"), prompt):
                    updated_claim = self.store.save_claim_prompt(claim["claimId"], prompt)
                    if updated_claim:
                        alerts.append(
                            {
                                "claimId": claim["claimId"],
                                "claimVersion": updated_claim["version"],
                                "volunteerId": claim["volunteerId"],
                                "prompt": prompt,
                            }
                        )
                rem_unmet_b -= int(claim["blankets"])
                rem_unmet_j -= int(claim["jackets"])

        if alerts:
            self.store.append_ledger(
                {
                    "entryId": new_id("LED"),
                    "eventType": LedgerEvent.REROUTE_ALERT_SENT,
                    "timestamp": utc_now_iso(),
                    "actor": "reconciler",
                    "summary": f"Dispatched {len(alerts)} mid-route reroute alert(s) after {shelter_id} need changed.",
                    "details": {"shelterId": shelter_id, "alertCount": len(alerts)},
                }
            )
        return alerts

    @staticmethod
    def _rank_reroute_shelters(
        origin_shelter: dict[str, Any],
        claim: dict[str, Any],
        shelters: list[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        ranked = []
        for s in shelters:
            if s["shelterId"] == origin_shelter["shelterId"]:
                continue
            unmet_b, unmet_j = shelter_remaining_need(s)
            if unmet_b == 0 and unmet_j == 0:
                continue
            fit = min(unmet_b, int(claim["blankets"])) + min(unmet_j, int(claim["jackets"]))
            dist = haversine_km(origin_shelter["lat"], origin_shelter["lng"], s["lat"], s["lng"])
            score = fit * 3 + URGENCY_WEIGHT.get(s["urgency"], 1) * 10 - dist
            ranked.append(
                {
                    "shelterId": s["shelterId"],
                    "name": s["name"],
                    "neighborhood": s["neighborhood"],
                    "urgency": s["urgency"],
                    "unmetBlankets": unmet_b,
                    "unmetJackets": unmet_j,
                    "distanceKm": dist,
                    "_score": score,
                }
            )
        ranked.sort(key=lambda item: item["_score"], reverse=True)
        for item in ranked:
            item.pop("_score", None)
        return ranked

    def reset_demo(self) -> dict[str, Any]:
        self.store.reset_seed()
        self._emit_state("DEMO_RESET", {})
        return self.get_state()
