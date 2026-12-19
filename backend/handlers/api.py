"""API Gateway HTTP API Lambda handler for Blanket Run."""

from __future__ import annotations

import hmac
import json
import os
from typing import Any

from core.models import ConflictError, ContentionError, NotFoundError, ValidationError
from core.service import BlanketRunService
from core.store import DynamoStore

_SERVICE: BlanketRunService | None = None


def _get_service() -> BlanketRunService:
    global _SERVICE
    if _SERVICE is None:
        _SERVICE = BlanketRunService(DynamoStore())
    return _SERVICE


def _resp(
    status: int,
    body: dict[str, Any],
    extra_headers: dict[str, str] | None = None,
) -> dict[str, Any]:
    headers = {
        "Content-Type": "application/json",
        "Access-Control-Allow-Origin": "*",
        "Access-Control-Expose-Headers": "Retry-After",
    }
    if extra_headers:
        headers.update(extra_headers)
    return {
        "statusCode": status,
        "headers": headers,
        "body": json.dumps(body, default=str),
    }


def _parse_body(event: dict[str, Any]) -> dict[str, Any]:
    raw = event.get("body") or "{}"
    return json.loads(raw)


def _check_admin_key(event: dict[str, Any]) -> dict[str, Any] | None:
    expected = os.environ.get("ADMIN_KEY", "")
    if not expected:
        return _resp(403, {"error": "Forbidden: ADMIN_KEY is not configured on the server."})
    headers = {k.lower(): v for k, v in (event.get("headers") or {}).items()}
    provided = headers.get("x-admin-key") or ""
    if not provided or not hmac.compare_digest(provided, expected):
        return _resp(403, {"error": "Forbidden: valid X-Admin-Key header is required."})
    return None


def lambda_handler(event: dict[str, Any], _context: Any, service: BlanketRunService | None = None) -> dict[str, Any]:
    svc = service or _get_service()
    http = event.get("requestContext", {}).get("http", {})
    method = (http.get("method") or event.get("httpMethod") or "GET").upper()
    path = http.get("path") or event.get("rawPath") or event.get("path") or "/"
    params = event.get("pathParameters") or {}

    try:
        if method == "GET" and path.endswith("/state"):
            return _resp(200, svc.get_state())

        body = _parse_body(event)

        if method == "POST" and path.endswith("/bundles/intake"):
            created = svc.create_bundle_from_pile(
                point_id=body["pointId"],
                raw_notes=body["rawNotes"],
                label=body.get("label"),
            )
            return _resp(201, {"bundle": created, "state": svc.get_state()})

        if method == "POST" and "/bundles/" in path and path.endswith("/claim"):
            bundle_id = params.get("bundleId") or path.split("/")[-2]
            claim = svc.claim_bundle(
                bundle_id=bundle_id,
                volunteer_id=body["volunteerId"],
                shelter_id=body["shelterId"],
                lease_seconds=int(body.get("leaseSeconds", 1200)),
                request_id=body.get("requestId"),
            )
            return _resp(200, {"claim": claim, "state": svc.get_state()})

        if method == "POST" and "/claims/" in path and path.endswith("/pickup"):
            claim_id = params.get("claimId") or path.split("/")[-2]
            ver = body.get("version") if body.get("version") is not None else body.get("expectedVersion")
            claim = svc.pickup_claim(
                claim_id,
                body["volunteerId"],
                expected_version=ver,
                request_id=body.get("requestId"),
            )
            return _resp(200, {"claim": claim, "state": svc.get_state()})

        if method == "POST" and "/claims/" in path and path.endswith("/deliver"):
            claim_id = params.get("claimId") or path.split("/")[-2]
            ver = body.get("version") if body.get("version") is not None else body.get("expectedVersion")
            claim = svc.deliver_claim(
                claim_id,
                body["volunteerId"],
                expected_version=ver,
                request_id=body.get("requestId"),
            )
            return _resp(200, {"claim": claim, "state": svc.get_state()})

        if method == "POST" and "/claims/" in path and path.endswith("/reroute"):
            claim_id = params.get("claimId") or path.split("/")[-2]
            ver = body.get("version") if body.get("version") is not None else body.get("expectedVersion")
            claim = svc.reroute_claim(
                claim_id,
                body["newShelterId"],
                body["volunteerId"],
                expected_version=ver,
                request_id=body.get("requestId"),
            )
            return _resp(200, {"claim": claim, "state": svc.get_state()})

        if method == "POST" and "/claims/" in path and path.endswith("/return"):
            claim_id = params.get("claimId") or path.split("/")[-2]
            ver = body.get("version") if body.get("version") is not None else body.get("expectedVersion")
            claim = svc.return_claim(
                claim_id,
                body["volunteerId"],
                expected_version=ver,
                request_id=body.get("requestId"),
            )
            return _resp(200, {"claim": claim, "state": svc.get_state()})

        if method == "POST" and "/claims/" in path and path.endswith("/expire"):
            denied = _check_admin_key(event)
            if denied is not None:
                return denied
            claim_id = params.get("claimId") or path.split("/")[-2]
            claim = svc.expire_claim_lease(claim_id)
            return _resp(200, {"claim": claim, "state": svc.get_state()})

        if method == "PATCH" and "/shelters/" in path and path.endswith("/needs"):
            shelter_id = params.get("shelterId") or path.split("/")[-2]
            res = svc.update_shelter_need(
                shelter_id=shelter_id,
                blankets_needed=int(body["blanketsNeeded"]),
                jackets_needed=int(body["jacketsNeeded"]),
                urgency=body["urgency"],
            )
            return _resp(200, {**res, "state": svc.get_state()})

        if method == "POST" and path.endswith("/demo/reset"):
            denied = _check_admin_key(event)
            if denied is not None:
                return denied
            return _resp(200, {"state": svc.reset_demo()})

        return _resp(404, {"error": f"Route not found: {method} {path}"})
    except ContentionError as exc:
        return _resp(
            503,
            {"error": exc.message, "retryAfter": exc.retry_after},
            extra_headers={"Retry-After": str(exc.retry_after)},
        )
    except ConflictError as exc:
        return _resp(409, {"error": exc.message, "alternatives": exc.alternatives, "state": svc.get_state()})
    except NotFoundError as exc:
        return _resp(404, {"error": str(exc)})
    except (ValidationError, KeyError, ValueError) as exc:
        return _resp(400, {"error": str(exc)})
