"""SQS task queue + dead-letter queue setup."""
import os
import json
import boto3

TASK_QUEUE_NAME = os.environ.get("TASK_QUEUE_NAME", "fleet-task-queue")
DLQ_NAME = os.environ.get("DLQ_NAME", "fleet-task-dlq")
AWS_REGION = os.environ.get("AWS_REGION", "us-east-1")
MAX_RECEIVE_COUNT = 3  # after this many failed attempts, SQS routes the message to the DLQ


def sqs_client():
    return boto3.client("sqs", region_name=AWS_REGION)


def create_queues(sqs=None, visibility_timeout=30):
    """Creates the DLQ first, then the main queue with a redrive policy pointing
    at it — this is the fault-tolerance mechanism: a task that fails repeatedly
    (robot crash, bad payload, etc.) gets pulled out of the live queue after
    MAX_RECEIVE_COUNT attempts instead of blocking the queue forever.

    visibility_timeout defaults to AWS's typical 30s for real deployments;
    the interactive local demo passes a much shorter value so a failed task's
    retry is visible within seconds instead of half a minute.
    """
    sqs = sqs or sqs_client()

    dlq = sqs.create_queue(QueueName=DLQ_NAME)
    dlq_url = dlq["QueueUrl"]
    dlq_attrs = sqs.get_queue_attributes(QueueUrl=dlq_url, AttributeNames=["QueueArn"])
    dlq_arn = dlq_attrs["Attributes"]["QueueArn"]

    main = sqs.create_queue(
        QueueName=TASK_QUEUE_NAME,
        Attributes={
            "RedrivePolicy": json.dumps({
                "deadLetterTargetArn": dlq_arn,
                "maxReceiveCount": MAX_RECEIVE_COUNT,
            }),
            "VisibilityTimeout": str(visibility_timeout),
        },
    )
    return {"task_queue_url": main["QueueUrl"], "dlq_url": dlq_url}


def get_queue_url(sqs, name):
    return sqs.get_queue_url(QueueName=name)["QueueUrl"]
