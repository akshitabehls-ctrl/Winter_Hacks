"""Local FastAPI dev server running the identical BlanketRunService over HTTP."""

from __future__ import annotations

import hmac
import os
from typing import Any

from fastapi import Depends, FastAPI, Header
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from core.models import ConflictError, ContentionError, NotFoundError, ValidationError
from core.service import BlanketRunService
from core.store import MemoryStore


class ForbiddenError(Exception):
    """Raised when an admin endpoint is called without a matching X-Admin-Key (HTTP 403)."""


def require_admin_key(x_admin_key: str | None = Header(default=None, alias="X-Admin-Key")) -> None:
    expected = os.environ.get("ADMIN_KEY", "")
    if not expected:
        raise ForbiddenError("Forbidden: ADMIN_KEY is not configured on the server.")
    if not x_admin_key or not hmac.compare_digest(x_admin_key, expected):
        raise ForbiddenError("Forbidden: valid X-Admin-Key header is required.")


class IntakeBody(BaseModel):
    pointId: str
    rawNotes: str
    label: str | None = None


class ClaimBody(BaseModel):
    volunteerId: str
    shelterId: str
    expectedVersion: int | None = None
    leaseSeconds: int = 1200
    requestId: str | None = None


class VolunteerBody(BaseModel):
    volunteerId: str
    version: int | None = None
    expectedVersion: int | None = None
    requestId: str | None = None


class RerouteBody(BaseModel):
    volunteerId: str
    newShelterId: str
    version: int | None = None
    expectedVersion: int | None = None
    requestId: str | None = None


class ShelterNeedBody(BaseModel):
    blanketsNeeded: int
    jacketsNeeded: int
    urgency: str


store = MemoryStore()
service = BlanketRunService(store=store)

app = FastAPI(title="Blanket Run Local SAM Adapter")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.exception_handler(ContentionError)
async def _handle_contention(_req: Any, exc: ContentionError) -> JSONResponse:
    return JSONResponse(
        status_code=503,
        headers={"Retry-After": str(exc.retry_after)},
        content={"error": exc.message, "retryAfter": exc.retry_after},
    )


@app.exception_handler(ConflictError)
async def _handle_conflict(_req: Any, exc: ConflictError) -> JSONResponse:
    return JSONResponse(
        status_code=409,
        content={"error": exc.message, "alternatives": exc.alternatives, "state": service.get_state()},
    )


@app.exception_handler(NotFoundError)
async def _handle_not_found(_req: Any, exc: NotFoundError) -> JSONResponse:
    return JSONResponse(status_code=404, content={"error": str(exc)})


@app.exception_handler(ValidationError)
async def _handle_validation(_req: Any, exc: ValidationError) -> JSONResponse:
    return JSONResponse(status_code=400, content={"error": str(exc)})


@app.exception_handler(ForbiddenError)
async def _handle_forbidden(_req: Any, exc: ForbiddenError) -> JSONResponse:
    return JSONResponse(status_code=403, content={"error": str(exc)})


@app.get("/state")
def get_state() -> dict[str, Any]:
    return service.get_state()


@app.post("/bundles/intake", status_code=201)
def intake_bundle(body: IntakeBody) -> dict[str, Any]:
    created = service.create_bundle_from_pile(body.pointId, body.rawNotes, body.label)
    return {"bundle": created, "state": service.get_state()}


@app.post("/bundles/{bundle_id}/claim")
def claim_bundle(bundle_id: str, body: ClaimBody) -> dict[str, Any]:
    claim = service.claim_bundle(
        bundle_id,
        body.volunteerId,
        body.shelterId,
        lease_seconds=body.leaseSeconds,
        request_id=body.requestId,
    )
    return {"claim": claim, "state": service.get_state()}


@app.post("/claims/{claim_id}/pickup")
def pickup_claim(claim_id: str, body: VolunteerBody) -> dict[str, Any]:
    ver = body.version if body.version is not None else body.expectedVersion
    claim = service.pickup_claim(
        claim_id,
        body.volunteerId,
        expected_version=ver,
        request_id=body.requestId,
    )
    return {"claim": claim, "state": service.get_state()}


@app.post("/claims/{claim_id}/deliver")
def deliver_claim(claim_id: str, body: VolunteerBody) -> dict[str, Any]:
    ver = body.version if body.version is not None else body.expectedVersion
    claim = service.deliver_claim(
        claim_id,
        body.volunteerId,
        expected_version=ver,
        request_id=body.requestId,
    )
    return {"claim": claim, "state": service.get_state()}


@app.post("/claims/{claim_id}/reroute")
def reroute_claim(claim_id: str, body: RerouteBody) -> dict[str, Any]:
    ver = body.version if body.version is not None else body.expectedVersion
    claim = service.reroute_claim(
        claim_id,
        body.newShelterId,
        body.volunteerId,
        expected_version=ver,
        request_id=body.requestId,
    )
    return {"claim": claim, "state": service.get_state()}


@app.post("/claims/{claim_id}/return")
def return_claim(claim_id: str, body: VolunteerBody) -> dict[str, Any]:
    ver = body.version if body.version is not None else body.expectedVersion
    claim = service.return_claim(
        claim_id,
        body.volunteerId,
        expected_version=ver,
        request_id=body.requestId,
    )
    return {"claim": claim, "state": service.get_state()}


@app.post("/claims/{claim_id}/expire", dependencies=[Depends(require_admin_key)])
def expire_claim(claim_id: str) -> dict[str, Any]:
    claim = service.expire_claim_lease(claim_id)
    return {"claim": claim, "state": service.get_state()}


@app.patch("/shelters/{shelter_id}/needs")
def update_shelter(shelter_id: str, body: ShelterNeedBody) -> dict[str, Any]:
    res = service.update_shelter_need(shelter_id, body.blanketsNeeded, body.jacketsNeeded, body.urgency)
    return {**res, "state": service.get_state()}


@app.post("/demo/reset", dependencies=[Depends(require_admin_key)])
def reset_demo() -> dict[str, Any]:
    return {"state": service.reset_demo()}
