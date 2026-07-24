"""DynamoDB table access. Uses whatever endpoint boto3 is configured for —
real AWS in production/deployment, or a moto-mocked endpoint in tests."""
import os
import boto3

TASKS_TABLE = os.environ.get("TASKS_TABLE", "FleetTasks")
ROBOTS_TABLE = os.environ.get("ROBOTS_TABLE", "FleetRobots")
AWS_REGION = os.environ.get("AWS_REGION", "us-east-1")


def dynamo_resource():
    return boto3.resource("dynamodb", region_name=AWS_REGION)


def create_tables(dynamo=None):
    """Idempotent-ish table creation, used by local/test bootstrap and by
    infra setup scripts. Real deployments create these via the SAM template
    in infra/template.yaml instead."""
    dynamo = dynamo or dynamo_resource()
    existing = {t.name for t in dynamo.tables.all()}

    if TASKS_TABLE not in existing:
        dynamo.create_table(
            TableName=TASKS_TABLE,
            KeySchema=[{"AttributeName": "task_id", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "task_id", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )

    if ROBOTS_TABLE not in existing:
        dynamo.create_table(
            TableName=ROBOTS_TABLE,
            KeySchema=[{"AttributeName": "robot_id", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "robot_id", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )

    return dynamo
