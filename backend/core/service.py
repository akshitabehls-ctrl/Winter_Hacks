"""Blanket Run business service shared across AWS Lambda and local FastAPI."""

from __future__ import annotations

from typing import Any, Callable

from .models import (
    URGENCY_WEIGHT,
    BundleStatus,
    ClaimStatus,
    ConflictError,
    Urgency,
    ValidationError,
    haversine_km,
    parse_donation_pile,
    shelter_remaining_need,
    utc_now_iso,
)
from .store import Store, default_ttl_epoch, new_id


class BlanketRunService:
    def __init__(
        self,
        store: Store,
        broadcaster: Callable[[dict[str, Any]], None] | None = None,
    ) -> None:
        self.store = store
        self._broadcast = broadcaster or (lambda _msg: None)

    def _emit_state(self, event_name: str, payload: dict[str, Any] | None = None) -> None:
        self._broadcast(
            {
                "type": event_name,
                "payload": payload or {},
                "state": self.store.snapshot(),
            }
        )

    def get_state(self) -> dict[str, Any]:
        return self.store.snapshot()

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
            "createdAt": utc_now_iso(),
            "notes": parsed.summary,
        }
        ledger = {
            "entryId": new_id("LED"),
            "eventType": "PILE_SORTED",
            "timestamp": utc_now_iso(),
            "actor": "intake-coordinator",
            "summary": f"Sorted pile at {point_id} into {bundle_id} ({parsed.summary}).",
            "details": {"bundleId": bundle_id, "pointId": point_id, "damagedExcluded": parsed.damaged_excluded},
        }
        created = self.store.create_bundle(bundle, ledger)
        self._emit_state("BUNDLE_CREATED", {"bundle": created})
        return created

    def _suggest_alternatives(self, failed_bundle: dict[str, Any], target_shelter_id: str) -> list[dict[str, Any]]:
        points = {p["pointId"]: p for p in self.store.snapshot()["collectionPoints"]}
        origin = points.get(failed_bundle["pointId"])
        shelter = self.store.get_shelter(target_shelter_id)
        candidates = []
        for b in self.store.list_bundles():
            if b["status"] != BundleStatus.AVAILABLE or b["bundleId"] == failed_bundle["bundleId"]:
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
        expected_version: int | None = None,
        lease_seconds: int = 1200,
    ) -> dict[str, Any]:
        if not volunteer_id.strip():
            raise ValidationError("volunteerId is required")
        bundle = self.store.get_bundle(bundle_id)
        version_to_check = expected_version if expected_version is not None else int(bundle["version"])
        claim = {
            "claimId": new_id("CLM"),
            "bundleId": bundle_id,
            "pointId": bundle["pointId"],
            "volunteerId": volunteer_id,
            "targetShelterId": shelter_id,
            "blankets": int(bundle["blankets"]),
            "jackets": int(bundle["jackets"]),
            "status": ClaimStatus.CLAIMED,
            "ttlEpoch": default_ttl_epoch(lease_seconds),
            "createdAt": utc_now_iso(),
            "reroutePrompt": None,
        }
        ledger = {
            "entryId": new_id("LED"),
            "eventType": "BUNDLE_CLAIMED",
            "timestamp": utc_now_iso(),
            "actor": volunteer_id,
            "summary": (
                f"{volunteer_id} locked {bundle_id} ({bundle['blankets']}B/{bundle['jackets']}J) "
                f"for {shelter_id} [v{version_to_check}->v{version_to_check + 1}]."
            ),
            "details": {"bundleId": bundle_id, "claimId": claim["claimId"], "shelterId": shelter_id},
        }
        try:
            created = self.store.tx_claim_bundle(
                bundle_id=bundle_id,
                expected_version=version_to_check,
                volunteer_id=volunteer_id,
                shelter_id=shelter_id,
                claim=claim,
                ledger_entry=ledger,
            )
            self._emit_state("BUNDLE_CLAIMED", {"claim": created})
            return created
        except ConflictError as exc:
            latest = self.store.get_bundle(bundle_id)
            alts = self._suggest_alternatives(latest, shelter_id)
            self.store.append_ledger(
                {
                    "entryId": new_id("LED"),
                    "eventType": "CONFLICT_BLOCKED",
                    "timestamp": utc_now_iso(),
                    "actor": volunteer_id,
                    "summary": (
                        f"Prevented double-claim on {bundle_id} by {volunteer_id} "
                        f"(already claimed by {latest.get('claimedBy')})."
                    ),
                    "details": {"bundleId": bundle_id, "alternativesCount": len(alts)},
                }
            )
            self._emit_state("CONFLICT_BLOCKED", {"bundleId": bundle_id, "volunteerId": volunteer_id})
            raise ConflictError(exc.message, alternatives=alts) from exc

    def pickup_claim(self, claim_id: str, volunteer_id: str) -> dict[str, Any]:
        ledger = {
            "entryId": new_id("LED"),
            "eventType": "PICKUP_CONFIRMED",
            "timestamp": utc_now_iso(),
            "actor": volunteer_id,
            "summary": f"{volunteer_id} confirmed pickup for {claim_id} (now IN_TRANSIT).",
            "details": {"claimId": claim_id},
        }
        claim = self.store.tx_pickup_claim(claim_id, volunteer_id, ledger)
        self._emit_state("PICKUP_CONFIRMED", {"claim": claim})
        return claim

    def deliver_claim(self, claim_id: str, volunteer_id: str) -> dict[str, Any]:
        ledger = {
            "entryId": new_id("LED"),
            "eventType": "DELIVERED",
            "timestamp": utc_now_iso(),
            "actor": volunteer_id,
            "summary": f"{volunteer_id} delivered {claim_id} — stock & shelter fulfillment updated.",
            "details": {"claimId": claim_id},
        }
        claim = self.store.tx_deliver_claim(claim_id, volunteer_id, ledger)
        self._emit_state("DELIVERED", {"claim": claim})
        return claim

    def reroute_claim(self, claim_id: str, new_shelter_id: str, volunteer_id: str) -> dict[str, Any]:
        ledger = {
            "entryId": new_id("LED"),
            "eventType": "MIDROUTE_REROUTE",
            "timestamp": utc_now_iso(),
            "actor": volunteer_id,
            "summary": f"{volunteer_id} accepted mid-route reroute of {claim_id} to {new_shelter_id}.",
            "details": {"claimId": claim_id, "newShelterId": new_shelter_id},
        }
        claim = self.store.tx_reroute_claim(claim_id, new_shelter_id, volunteer_id, ledger)
        self._emit_state("MIDROUTE_REROUTE", {"claim": claim})
        return claim

    def return_claim(self, claim_id: str, volunteer_id: str) -> dict[str, Any]:
        claim = self.store.get_claim(claim_id)
        if claim["volunteerId"] != volunteer_id:
            raise ConflictError(f"Claim {claim_id} belongs to {claim['volunteerId']}.")
        ledger = {
            "entryId": new_id("LED"),
            "eventType": "SURPLUS_RETURNED",
            "timestamp": utc_now_iso(),
            "actor": volunteer_id,
            "summary": f"{volunteer_id} returned {claim_id} ({claim['bundleId']}) to collection hub.",
            "details": {"claimId": claim_id, "bundleId": claim["bundleId"]},
        }
        returned = self.store.tx_return_or_expire_claim(claim_id, ClaimStatus.RETURNED, ledger)
        self._emit_state("SURPLUS_RETURNED", {"claim": returned})
        return returned

    def expire_claim_lease(self, claim_id: str) -> dict[str, Any]:
        claim = self.store.get_claim(claim_id)
        ledger = {
            "entryId": new_id("LED"),
            "eventType": "LEASE_EXPIRED",
            "timestamp": utc_now_iso(),
            "actor": "ttl-reconciler",
            "summary": f"Pickup lease expired for {claim_id}; released {claim['bundleId']} back to AVAILABLE.",
            "details": {"claimId": claim_id, "bundleId": claim["bundleId"]},
        }
        expired = self.store.tx_return_or_expire_claim(claim_id, ClaimStatus.EXPIRED, ledger)
        self._emit_state("LEASE_EXPIRED", {"claim": expired})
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
            "eventType": "SHELTER_NEED_UPDATED",
            "timestamp": utc_now_iso(),
            "actor": shelter_id,
            "summary": f"{shelter_id} updated need to {blankets_needed}B / {jackets_needed}J (urgency={urgency}).",
            "details": {"shelterId": shelter_id, "blanketsNeeded": blankets_needed, "jacketsNeeded": jackets_needed},
        }
        updated = self.store.update_shelter_need(shelter_id, blankets_needed, jackets_needed, urgency, ledger)
        reroute_alerts = self.reconcile_shelter_change(shelter_id)
        self._emit_state("SHELTER_NEED_UPDATED", {"shelter": updated, "rerouteAlerts": reroute_alerts})
        return {"shelter": updated, "rerouteAlerts": reroute_alerts}

    def reconcile_shelter_change(self, shelter_id: str) -> list[dict[str, Any]]:
        """Detect over-committed active claims after a shelter need drop and suggest reroutes."""
        shelter = self.store.get_shelter(shelter_id)
        allowed_b = max(0, int(shelter["blanketsNeeded"]) - int(shelter["blanketsDelivered"]))
        allowed_j = max(0, int(shelter["jacketsNeeded"]) - int(shelter["jacketsDelivered"]))
        excess_b = int(shelter["blanketsCommitted"]) - allowed_b
        excess_j = int(shelter["jacketsCommitted"]) - allowed_j

        if excess_b <= 0 and excess_j <= 0:
            return []

        active_claims = [
            c
            for c in self.store.list_claims()
            if c["targetShelterId"] == shelter_id and c["status"] in (ClaimStatus.CLAIMED, ClaimStatus.IN_TRANSIT)
        ]
        # Prefer prompting IN_TRANSIT or most recently created claims whose cargo exceeds remaining need
        active_claims.sort(key=lambda c: c.get("createdAt", ""), reverse=True)

        shelters = self.store.list_shelters()
        alerts: list[dict[str, Any]] = []
        rem_excess_b = max(0, excess_b)
        rem_excess_j = max(0, excess_j)

        for claim in active_claims:
            if rem_excess_b <= 0 and rem_excess_j <= 0:
                break
            candidates = self._rank_reroute_shelters(shelter, claim, shelters)
            best = candidates[0] if candidates else None
            prompt = {
                "reason": (
                    f"{shelter['name']} reduced its need ({shelter['blanketsNeeded']}B/{shelter['jacketsNeeded']}J). "
                    f"Your shipment ({claim['blankets']}B/{claim['jackets']}J) now exceeds unmet demand."
                ),
                "excessBlankets": rem_excess_b,
                "excessJackets": rem_excess_j,
                "suggestedShelter": best,
                "createdAt": utc_now_iso(),
            }
            self.store.save_claim_prompt(claim["claimId"], prompt)
            alerts.append({"claimId": claim["claimId"], "volunteerId": claim["volunteerId"], "prompt": prompt})
            rem_excess_b -= int(claim["blankets"])
            rem_excess_j -= int(claim["jackets"])

        if alerts:
            self.store.append_ledger(
                {
                    "entryId": new_id("LED"),
                    "eventType": "REROUTE_ALERT_SENT",
                    "timestamp": utc_now_iso(),
                    "actor": "stream-reconciler",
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
        return self.store.snapshot()
