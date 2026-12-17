"""WebSocket $connect / $disconnect Lambda handlers + API Gateway broadcaster."""

from __future__ import annotations

import json
import os
import time
from typing import Any


def connect_handler(event: dict[str, Any], _context: Any) -> dict[str, Any]:
    import boto3

    conn_id = event["requestContext"]["connectionId"]
    table = boto3.resource("dynamodb").Table(os.environ["CONNECTIONS_TABLE"])
    table.put_item(
        Item={
            "connectionId": conn_id,
            "ttlEpoch": int(time.time()) + 7200,
        }
    )
    return {"statusCode": 200, "body": "Connected"}


def disconnect_handler(event: dict[str, Any], _context: Any) -> dict[str, Any]:
    import boto3

    conn_id = event["requestContext"]["connectionId"]
    table = boto3.resource("dynamodb").Table(os.environ["CONNECTIONS_TABLE"])
    table.delete_item(Key={"connectionId": conn_id})
    return {"statusCode": 200, "body": "Disconnected"}


def broadcast_ws(message: dict[str, Any]) -> None:
    """Broadcast a JSON event to all connected WebSocket clients, pruning stale connections."""
    endpoint = os.environ.get("WS_ENDPOINT")
    table_name = os.environ.get("CONNECTIONS_TABLE")
    if not endpoint or not table_name:
        return

    import boto3
    from botocore.exceptions import ClientError

    table = boto3.resource("dynamodb").Table(table_name)
    apigw = boto3.client("apigatewaymanagementapi", endpoint_url=endpoint)
    payload = json.dumps(message, default=str).encode("utf-8")

    for item in table.scan().get("Items", []):
        cid = item["connectionId"]
        try:
            apigw.post_to_connection(ConnectionId=cid, Data=payload)
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "GoneException":
                table.delete_item(Key={"connectionId": cid})
