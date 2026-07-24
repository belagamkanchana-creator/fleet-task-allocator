"""Thin AWS Lambda entry points. Each just parses the event body and delegates
to src.service — kept separate from the business logic so the logic itself
stays testable without any Lambda/API Gateway machinery involved.
"""
import json

from src import service


def _response(status_code, body):
    return {"statusCode": status_code, "body": json.dumps(body)}


def create_task_handler(event, context):
    body = json.loads(event.get("body") or "{}")
    task_id = service.create_task(payload=body.get("payload", {}))
    return _response(201, {"task_id": task_id})


def claim_task_handler(event, context):
    body = json.loads(event.get("body") or "{}")
    robot_id = body["robot_id"]
    task = service.claim_task(robot_id)
    if task is None:
        return _response(204, {})
    return _response(200, task)


def complete_task_handler(event, context):
    body = json.loads(event.get("body") or "{}")
    service.complete_task(
        task_id=body["task_id"],
        robot_id=body["robot_id"],
        receipt_handle=body["receipt_handle"],
    )
    return _response(200, {"status": "COMPLETED"})


def fail_task_handler(event, context):
    body = json.loads(event.get("body") or "{}")
    attempts = service.fail_task(
        task_id=body["task_id"],
        robot_id=body["robot_id"],
        receipt_handle=body.get("receipt_handle"),
    )
    return _response(200, {"attempts": attempts})
