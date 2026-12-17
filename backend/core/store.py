"""Storage abstraction with DynamoDB TransactWriteItems and thread-safe MemoryStore."""

from __future__ import annotations

import copy
import os
import threading
import time
import uuid
from typing import Any, Protocol

from .models import (
    BundleStatus,
    ClaimStatus,
    ConflictError,
    NotFoundError,
    utc_now_iso,
)
from .seed import build_seed_data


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
        expected_version: int,
        volunteer_id: str,
        shelter_id: str,
        claim: dict[str, Any],
        ledger_entry: dict[str, Any],
    ) -> dict[str, Any]: ...
    def tx_pickup_claim(self, claim_id: str, volunteer_id: str, ledger_entry: dict[str, Any]) -> dict[str, Any]: ...
    def tx_deliver_claim(self, claim_id: str, volunteer_id: str, ledger_entry: dict[str, Any]) -> dict[str, Any]: ...
    def tx_reroute_claim(
        self,
        claim_id: str,
        new_shelter_id: str,
        volunteer_id: str,
        ledger_entry: dict[str, Any],
    ) -> dict[str, Any]: ...
    def tx_return_or_expire_claim(
        self,
        claim_id: str,
        next_claim_status: str,
        ledger_entry: dict[str, Any],
    ) -> dict[str, Any]: ...
    def update_shelter_need(
        self,
        shelter_id: str,
        blankets_needed: int,
        jackets_needed: int,
        urgency: str,
        ledger_entry: dict[str, Any],
    ) -> dict[str, Any]: ...
    def append_ledger(self, entry: dict[str, Any]) -> None: ...
    def reset_seed(self) -> None: ...


class MemoryStore:
    """Thread-safe in-memory store with identical optimistic locking semantics to DynamoDB."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._data: dict[str, dict[str, dict[str, Any]]] = {}
        self._ledger: list[dict[str, Any]] = []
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
        expected_version: int,
        volunteer_id: str,
        shelter_id: str,
        claim: dict[str, Any],
        ledger_entry: dict[str, Any],
    ) -> dict[str, Any]:
        with self._lock:
            bundle = self._data["bundles"].get(bundle_id)
            if not bundle:
                raise NotFoundError(f"Bundle '{bundle_id}' not found")
            shelter = self._data["shelters"].get(shelter_id)
            if not shelter:
                raise NotFoundError(f"Shelter '{shelter_id}' not found")
            point = self._data["points"].get(bundle["pointId"])
            if not point:
                raise NotFoundError(f"CollectionPoint '{bundle['pointId']}' not found")

            # Optimistic concurrency guard mirroring DynamoDB ConditionExpression
            if bundle["status"] != BundleStatus.AVAILABLE or bundle["version"] != expected_version:
                raise ConflictError(
                    f"Bundle {bundle_id} was already claimed by {bundle.get('claimedBy') or 'another volunteer'} "
                    f"(status={bundle['status']}, version={bundle['version']})."
                )

            bundle["status"] = BundleStatus.CLAIMED
            bundle["version"] += 1
            bundle["claimedBy"] = volunteer_id
            bundle["claimId"] = claim["claimId"]

            point["availableBlankets"] -= int(bundle["blankets"])
            point["availableJackets"] -= int(bundle["jackets"])
            point["reservedBlankets"] += int(bundle["blankets"])
            point["reservedJackets"] += int(bundle["jackets"])

            shelter["blanketsCommitted"] += int(bundle["blankets"])
            shelter["jacketsCommitted"] += int(bundle["jackets"])

            self._data["claims"][claim["claimId"]] = copy.deepcopy(claim)
            self._ledger.append(copy.deepcopy(ledger_entry))
            return copy.deepcopy(claim)

    def tx_pickup_claim(self, claim_id: str, volunteer_id: str, ledger_entry: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            claim = self._data["claims"].get(claim_id)
            if not claim:
                raise NotFoundError(f"Claim '{claim_id}' not found")
            if claim["status"] != ClaimStatus.CLAIMED:
                raise ConflictError(f"Claim {claim_id} cannot be picked up from status {claim['status']}.")
            if claim["volunteerId"] != volunteer_id:
                raise ConflictError(f"Claim {claim_id} belongs to {claim['volunteerId']}.")

            bundle = self._data["bundles"][claim["bundleId"]]
            claim["status"] = ClaimStatus.IN_TRANSIT
            claim["ttlEpoch"] = None
            claim["pickedUpAt"] = utc_now_iso()
            bundle["status"] = BundleStatus.IN_TRANSIT
            bundle["version"] += 1
            self._ledger.append(copy.deepcopy(ledger_entry))
            return copy.deepcopy(claim)

    def tx_deliver_claim(self, claim_id: str, volunteer_id: str, ledger_entry: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            claim = self._data["claims"].get(claim_id)
            if not claim:
                raise NotFoundError(f"Claim '{claim_id}' not found")
            if claim["status"] not in (ClaimStatus.CLAIMED, ClaimStatus.IN_TRANSIT):
                raise ConflictError(f"Claim {claim_id} cannot be delivered from status {claim['status']}.")
            if claim["volunteerId"] != volunteer_id:
                raise ConflictError(f"Claim {claim_id} belongs to {claim['volunteerId']}.")

            bundle = self._data["bundles"][claim["bundleId"]]
            point = self._data["points"][bundle["pointId"]]
            shelter = self._data["shelters"][claim["targetShelterId"]]

            claim["status"] = ClaimStatus.DELIVERED
            claim["deliveredAt"] = utc_now_iso()
            bundle["status"] = BundleStatus.DELIVERED
            bundle["version"] += 1

            point["reservedBlankets"] = max(0, point["reservedBlankets"] - int(claim["blankets"]))
            point["reservedJackets"] = max(0, point["reservedJackets"] - int(claim["jackets"]))

            shelter["blanketsCommitted"] = max(0, shelter["blanketsCommitted"] - int(claim["blankets"]))
            shelter["jacketsCommitted"] = max(0, shelter["jacketsCommitted"] - int(claim["jackets"]))
            shelter["blanketsDelivered"] += int(claim["blankets"])
            shelter["jacketsDelivered"] += int(claim["jackets"])

            self._ledger.append(copy.deepcopy(ledger_entry))
            return copy.deepcopy(claim)

    def tx_reroute_claim(
        self,
        claim_id: str,
        new_shelter_id: str,
        volunteer_id: str,
        ledger_entry: dict[str, Any],
    ) -> dict[str, Any]:
        with self._lock:
            claim = self._data["claims"].get(claim_id)
            if not claim:
                raise NotFoundError(f"Claim '{claim_id}' not found")
            if claim["status"] not in (ClaimStatus.CLAIMED, ClaimStatus.IN_TRANSIT):
                raise ConflictError(f"Claim {claim_id} is {claim['status']} and cannot be rerouted.")
            if claim["volunteerId"] != volunteer_id:
                raise ConflictError(f"Claim {claim_id} belongs to {claim['volunteerId']}.")

            old_shelter = self._data["shelters"].get(claim["targetShelterId"])
            new_shelter = self._data["shelters"].get(new_shelter_id)
            if not old_shelter or not new_shelter:
                raise NotFoundError("Target shelter not found")

            old_shelter["blanketsCommitted"] = max(0, old_shelter["blanketsCommitted"] - int(claim["blankets"]))
            old_shelter["jacketsCommitted"] = max(0, old_shelter["jacketsCommitted"] - int(claim["jackets"]))
            new_shelter["blanketsCommitted"] += int(claim["blankets"])
            new_shelter["jacketsCommitted"] += int(claim["jackets"])

            claim["previousShelterId"] = claim["targetShelterId"]
            claim["targetShelterId"] = new_shelter_id
            claim["reroutePrompt"] = None
            self._ledger.append(copy.deepcopy(ledger_entry))
            return copy.deepcopy(claim)

    def tx_return_or_expire_claim(
        self,
        claim_id: str,
        next_claim_status: str,
        ledger_entry: dict[str, Any],
    ) -> dict[str, Any]:
        with self._lock:
            claim = self._data["claims"].get(claim_id)
            if not claim:
                raise NotFoundError(f"Claim '{claim_id}' not found")
            if claim["status"] not in (ClaimStatus.CLAIMED, ClaimStatus.IN_TRANSIT):
                raise ConflictError(f"Claim {claim_id} already finalized ({claim['status']}).")

            bundle = self._data["bundles"][claim["bundleId"]]
            point = self._data["points"][bundle["pointId"]]
            shelter = self._data["shelters"][claim["targetShelterId"]]

            claim["status"] = next_claim_status
            claim["reroutePrompt"] = None
            bundle["status"] = BundleStatus.AVAILABLE
            bundle["version"] += 1
            bundle["claimedBy"] = None
            bundle["claimId"] = None

            point["reservedBlankets"] = max(0, point["reservedBlankets"] - int(claim["blankets"]))
            point["reservedJackets"] = max(0, point["reservedJackets"] - int(claim["jackets"]))
            point["availableBlankets"] += int(claim["blankets"])
            point["availableJackets"] += int(claim["jackets"])

            shelter["blanketsCommitted"] = max(0, shelter["blanketsCommitted"] - int(claim["blankets"]))
            shelter["jacketsCommitted"] = max(0, shelter["jacketsCommitted"] - int(claim["jackets"]))

            self._ledger.append(copy.deepcopy(ledger_entry))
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
            shelter["version"] += 1
            shelter["updatedAt"] = utc_now_iso()
            self._ledger.append(copy.deepcopy(ledger_entry))
            return copy.deepcopy(shelter)

    def save_claim_prompt(self, claim_id: str, prompt: dict[str, Any]) -> None:
        with self._lock:
            if claim_id in self._data["claims"]:
                self._data["claims"][claim_id]["reroutePrompt"] = copy.deepcopy(prompt)

    def append_ledger(self, entry: dict[str, Any]) -> None:
        with self._lock:
            self._ledger.append(copy.deepcopy(entry))


class DynamoStore:
    """Production AWS DynamoDB store using Conditional Writes and TransactWriteItems."""

    def __init__(self) -> None:
        import boto3
        from botocore.exceptions import ClientError

        self._client_error = ClientError
        self._ddb = boto3.resource("dynamodb")
        self._client = boto3.client("dynamodb")
        self._points_name = os.environ["COLLECTION_POINTS_TABLE"]
        self._bundles_name = os.environ["BUNDLES_TABLE"]
        self._shelters_name = os.environ["SHELTERS_TABLE"]
        self._claims_name = os.environ["CLAIMS_TABLE"]
        self._ledger_name = os.environ["LEDGER_TABLE"]

        self._points = self._ddb.Table(self._points_name)
        self._bundles = self._ddb.Table(self._bundles_name)
        self._shelters = self._ddb.Table(self._shelters_name)
        self._claims = self._ddb.Table(self._claims_name)
        self._ledger = self._ddb.Table(self._ledger_name)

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

    def _scan_all(self, table: Any) -> list[dict[str, Any]]:
        resp = table.scan()
        return [self._from_ddb(i) for i in resp.get("Items", [])]

    def snapshot(self) -> dict[str, list[dict[str, Any]]]:
        ledger = sorted(self._scan_all(self._ledger), key=lambda e: e.get("timestamp", ""), reverse=True)[:60]
        return {
            "collectionPoints": self._scan_all(self._points),
            "bundles": self._scan_all(self._bundles),
            "shelters": self._scan_all(self._shelters),
            "claims": self._scan_all(self._claims),
            "ledger": ledger,
        }

    def get_bundle(self, bundle_id: str) -> dict[str, Any]:
        item = self._bundles.get_item(Key={"bundleId": bundle_id}).get("Item")
        if not item:
            raise NotFoundError(f"Bundle '{bundle_id}' not found")
        return self._from_ddb(item)

    def get_shelter(self, shelter_id: str) -> dict[str, Any]:
        item = self._shelters.get_item(Key={"shelterId": shelter_id}).get("Item")
        if not item:
            raise NotFoundError(f"Shelter '{shelter_id}' not found")
        return self._from_ddb(item)

    def get_claim(self, claim_id: str) -> dict[str, Any]:
        item = self._claims.get_item(Key={"claimId": claim_id}).get("Item")
        if not item:
            raise NotFoundError(f"Claim '{claim_id}' not found")
        return self._from_ddb(item)

    def get_point(self, point_id: str) -> dict[str, Any]:
        item = self._points.get_item(Key={"pointId": point_id}).get("Item")
        if not item:
            raise NotFoundError(f"CollectionPoint '{point_id}' not found")
        return self._from_ddb(item)

    def list_bundles(self) -> list[dict[str, Any]]:
        return self._scan_all(self._bundles)

    def list_shelters(self) -> list[dict[str, Any]]:
        return self._scan_all(self._shelters)

    def list_claims(self) -> list[dict[str, Any]]:
        return self._scan_all(self._claims)

    def create_bundle(self, bundle: dict[str, Any], ledger_entry: dict[str, Any]) -> dict[str, Any]:
        from boto3.dynamodb.types import TypeSerializer

        ser = TypeSerializer()
        self._client.transact_write_items(
            TransactItems=[
                {
                    "Put": {
                        "TableName": self._bundles_name,
                        "Item": {k: ser.serialize(v) for k, v in bundle.items() if v is not None},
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
                        "Item": {k: ser.serialize(v) for k, v in ledger_entry.items()},
                    }
                },
            ]
        )
        return bundle

    def tx_claim_bundle(
        self,
        bundle_id: str,
        expected_version: int,
        volunteer_id: str,
        shelter_id: str,
        claim: dict[str, Any],
        ledger_entry: dict[str, Any],
    ) -> dict[str, Any]:
        from boto3.dynamodb.types import TypeSerializer

        bundle = self.get_bundle(bundle_id)
        ser = TypeSerializer()
        try:
            self._client.transact_write_items(
                TransactItems=[
                    {
                        "Update": {
                            "TableName": self._bundles_name,
                            "Key": {"bundleId": {"S": bundle_id}},
                            "ConditionExpression": "#s = :avail AND #v = :ver",
                            "UpdateExpression": "SET #s = :claimed, #v = #v + :one, claimedBy = :vol, claimId = :cid",
                            "ExpressionAttributeNames": {"#s": "status", "#v": "version"},
                            "ExpressionAttributeValues": {
                                ":avail": {"S": BundleStatus.AVAILABLE},
                                ":ver": {"N": str(expected_version)},
                                ":claimed": {"S": BundleStatus.CLAIMED},
                                ":one": {"N": "1"},
                                ":vol": {"S": volunteer_id},
                                ":cid": {"S": claim["claimId"]},
                            },
                        }
                    },
                    {
                        "Update": {
                            "TableName": self._points_name,
                            "Key": {"pointId": {"S": bundle["pointId"]}},
                            "UpdateExpression": (
                                "ADD availableBlankets :negB, availableJackets :negJ, "
                                "reservedBlankets :b, reservedJackets :j"
                            ),
                            "ExpressionAttributeValues": {
                                ":negB": {"N": str(-int(bundle["blankets"]))},
                                ":negJ": {"N": str(-int(bundle["jackets"]))},
                                ":b": {"N": str(bundle["blankets"])},
                                ":j": {"N": str(bundle["jackets"])},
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
                                ":b": {"N": str(bundle["blankets"])},
                                ":j": {"N": str(bundle["jackets"])},
                            },
                        }
                    },
                    {
                        "Put": {
                            "TableName": self._claims_name,
                            "Item": {k: ser.serialize(v) for k, v in claim.items() if v is not None},
                            "ConditionExpression": "attribute_not_exists(claimId)",
                        }
                    },
                    {
                        "Put": {
                            "TableName": self._ledger_name,
                            "Item": {k: ser.serialize(v) for k, v in ledger_entry.items()},
                        }
                    },
                ]
            )
            return claim
        except self._client_error as exc:
            if exc.response["Error"]["Code"] == "TransactionCanceledException":
                raise ConflictError(f"Bundle {bundle_id} was already claimed concurrently.") from exc
            raise

    def tx_pickup_claim(self, claim_id: str, volunteer_id: str, ledger_entry: dict[str, Any]) -> dict[str, Any]:
        from boto3.dynamodb.types import TypeSerializer

        claim = self.get_claim(claim_id)
        ser = TypeSerializer()
        now = utc_now_iso()
        try:
            self._client.transact_write_items(
                TransactItems=[
                    {
                        "Update": {
                            "TableName": self._claims_name,
                            "Key": {"claimId": {"S": claim_id}},
                            "ConditionExpression": "#s = :claimed AND volunteerId = :vol",
                            "UpdateExpression": "SET #s = :transit, pickedUpAt = :now REMOVE ttlEpoch",
                            "ExpressionAttributeNames": {"#s": "status"},
                            "ExpressionAttributeValues": {
                                ":claimed": {"S": ClaimStatus.CLAIMED},
                                ":vol": {"S": volunteer_id},
                                ":transit": {"S": ClaimStatus.IN_TRANSIT},
                                ":now": {"S": now},
                            },
                        }
                    },
                    {
                        "Update": {
                            "TableName": self._bundles_name,
                            "Key": {"bundleId": {"S": claim["bundleId"]}},
                            "UpdateExpression": "SET #s = :transit ADD #v :one",
                            "ExpressionAttributeNames": {"#s": "status", "#v": "version"},
                            "ExpressionAttributeValues": {":transit": {"S": BundleStatus.IN_TRANSIT}, ":one": {"N": "1"}},
                        }
                    },
                    {
                        "Put": {
                            "TableName": self._ledger_name,
                            "Item": {k: ser.serialize(v) for k, v in ledger_entry.items()},
                        }
                    },
                ]
            )
            return self.get_claim(claim_id)
        except self._client_error as exc:
            if exc.response["Error"]["Code"] == "TransactionCanceledException":
                raise ConflictError(f"Cannot pick up claim {claim_id}.") from exc
            raise

    def tx_deliver_claim(self, claim_id: str, volunteer_id: str, ledger_entry: dict[str, Any]) -> dict[str, Any]:
        from boto3.dynamodb.types import TypeSerializer

        claim = self.get_claim(claim_id)
        bundle = self.get_bundle(claim["bundleId"])
        ser = TypeSerializer()
        now = utc_now_iso()
        try:
            self._client.transact_write_items(
                TransactItems=[
                    {
                        "Update": {
                            "TableName": self._claims_name,
                            "Key": {"claimId": {"S": claim_id}},
                            "ConditionExpression": "(#s = :claimed OR #s = :transit) AND volunteerId = :vol",
                            "UpdateExpression": "SET #s = :deliv, deliveredAt = :now",
                            "ExpressionAttributeNames": {"#s": "status"},
                            "ExpressionAttributeValues": {
                                ":claimed": {"S": ClaimStatus.CLAIMED},
                                ":transit": {"S": ClaimStatus.IN_TRANSIT},
                                ":vol": {"S": volunteer_id},
                                ":deliv": {"S": ClaimStatus.DELIVERED},
                                ":now": {"S": now},
                            },
                        }
                    },
                    {
                        "Update": {
                            "TableName": self._bundles_name,
                            "Key": {"bundleId": {"S": claim["bundleId"]}},
                            "UpdateExpression": "SET #s = :deliv ADD #v :one",
                            "ExpressionAttributeNames": {"#s": "status", "#v": "version"},
                            "ExpressionAttributeValues": {":deliv": {"S": BundleStatus.DELIVERED}, ":one": {"N": "1"}},
                        }
                    },
                    {
                        "Update": {
                            "TableName": self._points_name,
                            "Key": {"pointId": {"S": bundle["pointId"]}},
                            "UpdateExpression": "ADD reservedBlankets :negB, reservedJackets :negJ",
                            "ExpressionAttributeValues": {
                                ":negB": {"N": str(-int(claim["blankets"]))},
                                ":negJ": {"N": str(-int(claim["jackets"]))},
                            },
                        }
                    },
                    {
                        "Update": {
                            "TableName": self._shelters_name,
                            "Key": {"shelterId": {"S": claim["targetShelterId"]}},
                            "UpdateExpression": (
                                "ADD blanketsCommitted :negB, jacketsCommitted :negJ, "
                                "blanketsDelivered :b, jacketsDelivered :j"
                            ),
                            "ExpressionAttributeValues": {
                                ":negB": {"N": str(-int(claim["blankets"]))},
                                ":negJ": {"N": str(-int(claim["jackets"]))},
                                ":b": {"N": str(claim["blankets"])},
                                ":j": {"N": str(claim["jackets"])},
                            },
                        }
                    },
                    {
                        "Put": {
                            "TableName": self._ledger_name,
                            "Item": {k: ser.serialize(v) for k, v in ledger_entry.items()},
                        }
                    },
                ]
            )
            return self.get_claim(claim_id)
        except self._client_error as exc:
            if exc.response["Error"]["Code"] == "TransactionCanceledException":
                raise ConflictError(f"Cannot deliver claim {claim_id}.") from exc
            raise

    def tx_reroute_claim(
        self,
        claim_id: str,
        new_shelter_id: str,
        volunteer_id: str,
        ledger_entry: dict[str, Any],
    ) -> dict[str, Any]:
        from boto3.dynamodb.types import TypeSerializer

        claim = self.get_claim(claim_id)
        ser = TypeSerializer()
        try:
            self._client.transact_write_items(
                TransactItems=[
                    {
                        "Update": {
                            "TableName": self._claims_name,
                            "Key": {"claimId": {"S": claim_id}},
                            "ConditionExpression": "(#s = :claimed OR #s = :transit) AND volunteerId = :vol",
                            "UpdateExpression": (
                                "SET targetShelterId = :newS, previousShelterId = :oldS REMOVE reroutePrompt"
                            ),
                            "ExpressionAttributeNames": {"#s": "status"},
                            "ExpressionAttributeValues": {
                                ":claimed": {"S": ClaimStatus.CLAIMED},
                                ":transit": {"S": ClaimStatus.IN_TRANSIT},
                                ":vol": {"S": volunteer_id},
                                ":newS": {"S": new_shelter_id},
                                ":oldS": {"S": claim["targetShelterId"]},
                            },
                        }
                    },
                    {
                        "Update": {
                            "TableName": self._shelters_name,
                            "Key": {"shelterId": {"S": claim["targetShelterId"]}},
                            "UpdateExpression": "ADD blanketsCommitted :negB, jacketsCommitted :negJ",
                            "ExpressionAttributeValues": {
                                ":negB": {"N": str(-int(claim["blankets"]))},
                                ":negJ": {"N": str(-int(claim["jackets"]))},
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
                                ":b": {"N": str(claim["blankets"])},
                                ":j": {"N": str(claim["jackets"])},
                            },
                        }
                    },
                    {
                        "Put": {
                            "TableName": self._ledger_name,
                            "Item": {k: ser.serialize(v) for k, v in ledger_entry.items()},
                        }
                    },
                ]
            )
            return self.get_claim(claim_id)
        except self._client_error as exc:
            if exc.response["Error"]["Code"] == "TransactionCanceledException":
                raise ConflictError(f"Cannot reroute claim {claim_id}.") from exc
            raise

    def tx_return_or_expire_claim(
        self,
        claim_id: str,
        next_claim_status: str,
        ledger_entry: dict[str, Any],
    ) -> dict[str, Any]:
        from boto3.dynamodb.types import TypeSerializer

        claim = self.get_claim(claim_id)
        bundle = self.get_bundle(claim["bundleId"])
        ser = TypeSerializer()
        try:
            self._client.transact_write_items(
                TransactItems=[
                    {
                        "Update": {
                            "TableName": self._claims_name,
                            "Key": {"claimId": {"S": claim_id}},
                            "ConditionExpression": "#s = :claimed OR #s = :transit",
                            "UpdateExpression": "SET #s = :next REMOVE reroutePrompt",
                            "ExpressionAttributeNames": {"#s": "status"},
                            "ExpressionAttributeValues": {
                                ":claimed": {"S": ClaimStatus.CLAIMED},
                                ":transit": {"S": ClaimStatus.IN_TRANSIT},
                                ":next": {"S": next_claim_status},
                            },
                        }
                    },
                    {
                        "Update": {
                            "TableName": self._bundles_name,
                            "Key": {"bundleId": {"S": claim["bundleId"]}},
                            "UpdateExpression": "SET #s = :avail ADD #v :one REMOVE claimedBy, claimId",
                            "ExpressionAttributeNames": {"#s": "status", "#v": "version"},
                            "ExpressionAttributeValues": {
                                ":avail": {"S": BundleStatus.AVAILABLE},
                                ":one": {"N": "1"},
                            },
                        }
                    },
                    {
                        "Update": {
                            "TableName": self._points_name,
                            "Key": {"pointId": {"S": bundle["pointId"]}},
                            "UpdateExpression": (
                                "ADD reservedBlankets :negB, reservedJackets :negJ, "
                                "availableBlankets :b, availableJackets :j"
                            ),
                            "ExpressionAttributeValues": {
                                ":negB": {"N": str(-int(claim["blankets"]))},
                                ":negJ": {"N": str(-int(claim["jackets"]))},
                                ":b": {"N": str(claim["blankets"])},
                                ":j": {"N": str(claim["jackets"])},
                            },
                        }
                    },
                    {
                        "Update": {
                            "TableName": self._shelters_name,
                            "Key": {"shelterId": {"S": claim["targetShelterId"]}},
                            "UpdateExpression": "ADD blanketsCommitted :negB, jacketsCommitted :negJ",
                            "ExpressionAttributeValues": {
                                ":negB": {"N": str(-int(claim["blankets"]))},
                                ":negJ": {"N": str(-int(claim["jackets"]))},
                            },
                        }
                    },
                    {
                        "Put": {
                            "TableName": self._ledger_name,
                            "Item": {k: ser.serialize(v) for k, v in ledger_entry.items()},
                        }
                    },
                ]
            )
            return self.get_claim(claim_id)
        except self._client_error as exc:
            if exc.response["Error"]["Code"] == "TransactionCanceledException":
                raise ConflictError(f"Claim {claim_id} already finalized.") from exc
            raise

    def update_shelter_need(
        self,
        shelter_id: str,
        blankets_needed: int,
        jackets_needed: int,
        urgency: str,
        ledger_entry: dict[str, Any],
    ) -> dict[str, Any]:
        from boto3.dynamodb.types import TypeSerializer

        ser = TypeSerializer()
        self._client.transact_write_items(
            TransactItems=[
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
                        "Item": {k: ser.serialize(v) for k, v in ledger_entry.items()},
                    }
                },
            ]
        )
        return self.get_shelter(shelter_id)

    def save_claim_prompt(self, claim_id: str, prompt: dict[str, Any]) -> None:
        self._claims.update_item(
            Key={"claimId": claim_id},
            UpdateExpression="SET reroutePrompt = :p",
            ExpressionAttributeValues={":p": prompt},
        )

    def append_ledger(self, entry: dict[str, Any]) -> None:
        self._ledger.put_item(Item=entry)

    def reset_seed(self) -> None:
        seed = build_seed_data()
        for table, items in [
            (self._points, seed["collection_points"]),
            (self._bundles, seed["bundles"]),
            (self._shelters, seed["shelters"]),
            (self._ledger, seed["ledger"]),
        ]:
            for item in items:
                table.put_item(Item={k: v for k, v in item.items() if v is not None})


def new_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:6].upper()}"


def default_ttl_epoch(seconds: int = 1200) -> int:
    return int(time.time()) + seconds
