import os

import boto3
import pytest
from moto import mock_aws

os.environ.setdefault("AWS_ACCESS_KEY_ID", "testing")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "testing")
os.environ.setdefault("AWS_SECURITY_TOKEN", "testing")
os.environ.setdefault("AWS_SESSION_TOKEN", "testing")
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")


@pytest.fixture
def aws():
    """Spins up fully-mocked DynamoDB + SQS for the duration of one test —
    no network calls, no real AWS account needed."""
    with mock_aws():
        from src.db import create_tables, dynamo_resource
        from src.queue import create_queues, sqs_client

        dynamo = dynamo_resource()
        create_tables(dynamo)
        sqs = sqs_client()
        queues = create_queues(sqs)

        yield {"dynamo": dynamo, "sqs": sqs, **queues}
