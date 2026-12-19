"""Core domain constants, exceptions, pile parser, and geospatial helpers."""

from __future__ import annotations

import math
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any


class ConflictError(Exception):
    """Raised when optimistic locking or state precondition fails (HTTP 409)."""

    def __init__(self, message: str, alternatives: list[dict[str, Any]] | None = None):
        super().__init__(message)
        self.message = message
        self.alternatives = alternatives or []


class ContentionError(Exception):
    """Raised when transient DynamoDB TransactionConflict retries are exhausted (HTTP 503)."""

    def __init__(
        self,
        message: str = "System is busy handling concurrent updates at this hub. Please try again.",
        retry_after: int = 1,
    ):
        super().__init__(message)
        self.message = message
        self.retry_after = retry_after


class NotFoundError(Exception):
    """Raised when a requested entity does not exist (HTTP 404)."""


class ValidationError(Exception):
    """Raised when request payload or state transition is invalid (HTTP 400)."""


class BundleStatus:
    AVAILABLE = "AVAILABLE"
    CLAIMED = "CLAIMED"
    IN_TRANSIT = "IN_TRANSIT"
    DELIVERED = "DELIVERED"


class ClaimStatus:
    CLAIMED = "CLAIMED"
    IN_TRANSIT = "IN_TRANSIT"
    DELIVERED = "DELIVERED"
    EXPIRED = "EXPIRED"
    RETURNED = "RETURNED"


class LedgerEvent:
    SYSTEM_SEEDED = "SYSTEM_SEEDED"
    PILE_SORTED = "PILE_SORTED"
    CLAIM = "CLAIM"
    CONFLICT_BLOCKED = "CONFLICT_BLOCKED"
    PICKUP_CONFIRMED = "PICKUP_CONFIRMED"
    LEASE_EXPIRED = "LEASE_EXPIRED"
    SHELTER_NEED_UPDATED = "SHELTER_NEED_UPDATED"
    REROUTE_ALERT_SENT = "REROUTE_ALERT_SENT"
    MIDROUTE_REROUTE = "MIDROUTE_REROUTE"
    RETURN_TO_HUB = "RETURN_TO_HUB"
    DELIVERED = "DELIVERED"


class Urgency:
    LOW = "LOW"
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"
    CRITICAL = "CRITICAL"


URGENCY_WEIGHT = {
    Urgency.CRITICAL: 4,
    Urgency.HIGH: 3,
    Urgency.MEDIUM: 2,
    Urgency.LOW: 1,
}


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Compute great-circle distance in kilometers between two coordinates."""
    radius = 6371.0
    d_lat = math.radians(lat2 - lat1)
    d_lng = math.radians(lng2 - lng1)
    a = (
        math.sin(d_lat / 2) ** 2
        + math.cos(math.radians(lat1))
        * math.cos(math.radians(lat2))
        * math.sin(d_lng / 2) ** 2
    )
    return round(2 * radius * math.asin(math.sqrt(a)), 2)


@dataclass
class ParsedPile:
    blankets: int
    jackets: int
    damaged_excluded: int
    summary: str


def parse_donation_pile(raw_notes: str) -> ParsedPile:
    """Parse messy volunteer intake text into structured blanket/jacket counts.

    Examples:
        "2 big bags: 12 wool blankets, 8 winter jackets, 3 torn"
        -> blankets=12, jackets=8, damaged_excluded=3
    """
    text = raw_notes.lower()

    def _sum_matches(patterns: list[str]) -> int:
        total = 0
        for pat in patterns:
            for match in re.finditer(pat, text):
                total += int(match.group(1))
        return total

    damaged = _sum_matches([r"(\d+)\s+(?:torn|damaged|wet|unusable|ripped)"])
    blankets = _sum_matches([r"(\d+)\s+(?:[a-z]+\s+)?blankets?"])
    jackets = _sum_matches([r"(\d+)\s+(?:[a-z]+\s+)?(?:jackets?|coats?|parkas?)"])

    if blankets == 0 and jackets == 0:
        raise ValidationError(
            "Could not detect blankets or jackets in intake note (e.g. '10 wool blankets, 6 jackets')."
        )

    parts = []
    if blankets:
        parts.append(f"{blankets} blankets")
    if jackets:
        parts.append(f"{jackets} jackets")
    if damaged:
        parts.append(f"{damaged} damaged excluded")
    return ParsedPile(
        blankets=blankets,
        jackets=jackets,
        damaged_excluded=damaged,
        summary=", ".join(parts),
    )


def shelter_remaining_need(shelter: dict[str, Any]) -> tuple[int, int]:
    """Return (unmet_blankets, unmet_jackets) excluding delivered and committed cargo."""
    req_b = int(shelter.get("blanketsNeeded", 0))
    req_j = int(shelter.get("jacketsNeeded", 0))
    del_b = int(shelter.get("blanketsDelivered", 0))
    del_j = int(shelter.get("jacketsDelivered", 0))
    com_b = int(shelter.get("blanketsCommitted", 0))
    com_j = int(shelter.get("jacketsCommitted", 0))
    return max(0, req_b - del_b - com_b), max(0, req_j - del_j - com_j)
