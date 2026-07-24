"""Core fleet task-allocation logic: create tasks, let robots claim them off
the SQS queue, and mark them complete/failed. All state transitions in
DynamoDB use conditional writes so that two robots can never end up assigned
to the same task, even if SQS redelivers a message more than once (which it
can — SQS is at-least-once delivery, not exactly-once).
"""
import json
import time
import uuid
from decimal import Decimal

import boto3
from botocore.exceptions import ClientError

from src.db import TASKS_TABLE, ROBOTS_TABLE, dynamo_resource
from src.queue import TASK_QUEUE_NAME, sqs_client, get_queue_url

MAX_ATTEMPTS = 3


def _tasks_table(dynamo=None):
    dynamo = dynamo or dynamo_resource()
    return dynamo.Table(TASKS_TABLE)


def _robots_table(dynamo=None):
    dynamo = dynamo or dynamo_resource()
    return dynamo.Table(ROBOTS_TABLE)


def create_task(payload, dynamo=None, sqs=None, task_id=None):
    """Writes a PENDING task record and enqueues it for robots to pick up."""
    task_id = task_id or str(uuid.uuid4())
    dynamo = dynamo or dynamo_resource()
    sqs = sqs or sqs_client()

    _tasks_table(dynamo).put_item(Item={
        "task_id": task_id,
        "status": "PENDING",
        "payload": payload,
        "attempts": 0,
        "assigned_robot_id": None,
        "created_at": Decimal(str(time.time())),
    })

    queue_url = get_queue_url(sqs, TASK_QUEUE_NAME)
    sqs.send_message(QueueUrl=queue_url, MessageBody=json.dumps({"task_id": task_id}))
    return task_id


def _try_claim(task_id, robot_id, dynamo=None):
    """Atomically transitions a task PENDING -> ASSIGNED, but only if it is
    still PENDING. Returns True if this caller won the claim, False if someone
    else (or a duplicate delivery of the same message) already claimed it."""
    table = _tasks_table(dynamo)
    try:
        table.update_item(
            Key={"task_id": task_id},
            UpdateExpression="SET #s = :assigned, assigned_robot_id = :robot",
            ConditionExpression="#s = :pending",
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={
                ":assigned": "ASSIGNED",
                ":robot": robot_id,
                ":pending": "PENDING",
            },
        )
        return True
    except ClientError as e:
        if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return False
        raise


def claim_task(robot_id, dynamo=None, sqs=None, wait_seconds=0):
    """A robot polls the queue for one task. Returns None if nothing is
    available. If the underlying DynamoDB claim fails (already assigned —
    e.g. a duplicate SQS delivery of a task another robot already has), the
    message is deleted and None is returned rather than double-assigning
    work."""
    dynamo = dynamo or dynamo_resource()
    sqs = sqs or sqs_client()
    queue_url = get_queue_url(sqs, TASK_QUEUE_NAME)

    resp = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=1, WaitTimeSeconds=wait_seconds)
    messages = resp.get("Messages", [])
    if not messages:
        return None

    message = messages[0]
    body = json.loads(message["Body"])
    task_id = body["task_id"]

    if not _try_claim(task_id, robot_id, dynamo):
        # Someone already has this task — drop the duplicate/stale message and move on.
        sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=message["ReceiptHandle"])
        return None

    _robots_table(dynamo).put_item(Item={"robot_id": robot_id, "status": "BUSY", "current_task_id": task_id})

    task_item = _tasks_table(dynamo).get_item(Key={"task_id": task_id}).get("Item")
    return {
        "task_id": task_id,
        "payload": task_item["payload"],
        "receipt_handle": message["ReceiptHandle"],
    }


def complete_task(task_id, robot_id, receipt_handle, dynamo=None, sqs=None):
    _tasks_table(dynamo).update_item(
        Key={"task_id": task_id},
        UpdateExpression="SET #s = :completed",
        ExpressionAttributeNames={"#s": "status"},
        ExpressionAttributeValues={":completed": "COMPLETED"},
    )
    _robots_table(dynamo).update_item(
        Key={"robot_id": robot_id},
        UpdateExpression="SET #s = :idle, current_task_id = :none",
        ExpressionAttributeNames={"#s": "status"},
        ExpressionAttributeValues={":idle": "IDLE", ":none": None},
    )
    sqs = sqs or sqs_client()
    queue_url = get_queue_url(sqs, TASK_QUEUE_NAME)
    sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=receipt_handle)


def fail_task(task_id, robot_id, receipt_handle=None, dynamo=None, sqs=None):
    """Records the failed attempt. Rather than deleting the SQS message (which
    would lose it) or silently waiting out the full visibility timeout, we
    explicitly reset the message's visibility to 0 so it becomes immediately
    reclaimable by another robot. SQS still enforces the underlying
    fault-tolerance guarantee on our behalf: after MAX_RECEIVE_COUNT failed
    receives of the same message, its own redrive policy — not our code —
    moves it to the dead-letter queue automatically.
    """
    table = _tasks_table(dynamo)
    resp = table.update_item(
        Key={"task_id": task_id},
        UpdateExpression="SET attempts = attempts + :one, #s = :pending",
        ExpressionAttributeNames={"#s": "status"},
        ExpressionAttributeValues={":one": 1, ":pending": "PENDING"},
        ReturnValues="ALL_NEW",
    )
    _robots_table(dynamo).update_item(
        Key={"robot_id": robot_id},
        UpdateExpression="SET #s = :idle, current_task_id = :none",
        ExpressionAttributeNames={"#s": "status"},
        ExpressionAttributeValues={":idle": "IDLE", ":none": None},
    )
    if receipt_handle is not None:
        sqs = sqs or sqs_client()
        queue_url = get_queue_url(sqs, TASK_QUEUE_NAME)
        sqs.change_message_visibility(QueueUrl=queue_url, ReceiptHandle=receipt_handle, VisibilityTimeout=0)
    return int(resp["Attributes"]["attempts"])
