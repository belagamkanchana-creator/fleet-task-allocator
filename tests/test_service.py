import threading

from src import service


def test_create_task_writes_pending_record_and_enqueues(aws):
    task_id = service.create_task({"pick_location": "A12"}, dynamo=aws["dynamo"], sqs=aws["sqs"])

    table = service._tasks_table(aws["dynamo"])
    item = table.get_item(Key={"task_id": task_id})["Item"]
    assert item["status"] == "PENDING"
    assert item["attempts"] == 0

    resp = aws["sqs"].receive_message(QueueUrl=aws["task_queue_url"])
    assert len(resp["Messages"]) == 1


def test_claim_task_assigns_and_marks_robot_busy(aws):
    task_id = service.create_task({"pick_location": "B3"}, dynamo=aws["dynamo"], sqs=aws["sqs"])

    claimed = service.claim_task("robot-1", dynamo=aws["dynamo"], sqs=aws["sqs"])
    assert claimed["task_id"] == task_id

    task_item = service._tasks_table(aws["dynamo"]).get_item(Key={"task_id": task_id})["Item"]
    assert task_item["status"] == "ASSIGNED"
    assert task_item["assigned_robot_id"] == "robot-1"

    robot_item = service._robots_table(aws["dynamo"]).get_item(Key={"robot_id": "robot-1"})["Item"]
    assert robot_item["status"] == "BUSY"


def test_claim_task_returns_none_when_queue_empty(aws):
    assert service.claim_task("robot-1", dynamo=aws["dynamo"], sqs=aws["sqs"]) is None


def test_complete_task_marks_completed_and_frees_robot(aws):
    task_id = service.create_task({"pick_location": "C7"}, dynamo=aws["dynamo"], sqs=aws["sqs"])
    claimed = service.claim_task("robot-1", dynamo=aws["dynamo"], sqs=aws["sqs"])

    service.complete_task(task_id, "robot-1", claimed["receipt_handle"], dynamo=aws["dynamo"], sqs=aws["sqs"])

    task_item = service._tasks_table(aws["dynamo"]).get_item(Key={"task_id": task_id})["Item"]
    assert task_item["status"] == "COMPLETED"
    robot_item = service._robots_table(aws["dynamo"]).get_item(Key={"robot_id": "robot-1"})["Item"]
    assert robot_item["status"] == "IDLE"


def test_fail_task_increments_attempts_and_reopens_task(aws):
    task_id = service.create_task({"pick_location": "D9"}, dynamo=aws["dynamo"], sqs=aws["sqs"])
    claimed = service.claim_task("robot-1", dynamo=aws["dynamo"], sqs=aws["sqs"])

    attempts = service.fail_task(task_id, "robot-1", claimed["receipt_handle"], dynamo=aws["dynamo"], sqs=aws["sqs"])
    assert attempts == 1

    task_item = service._tasks_table(aws["dynamo"]).get_item(Key={"task_id": task_id})["Item"]
    assert task_item["status"] == "PENDING"  # back in the pool for another robot to pick up

    robot_item = service._robots_table(aws["dynamo"]).get_item(Key={"robot_id": "robot-1"})["Item"]
    assert robot_item["status"] == "IDLE"


def test_concurrent_claims_never_double_assign_the_same_task(aws):
    """The core distributed-systems correctness guarantee: if two robots
    (or two duplicate SQS deliveries of the same message) both try to claim
    the same task_id at the same moment, exactly one must win. This directly
    exercises the DynamoDB conditional-write guard in _try_claim, independent
    of SQS's own delivery semantics — proving the guard holds even in the
    at-least-once-delivery edge case SQS itself warns about.
    """
    task_id = service.create_task({"pick_location": "E1"}, dynamo=aws["dynamo"], sqs=aws["sqs"])

    results = []
    lock = threading.Lock()

    def attempt_claim(robot_id):
        won = service._try_claim(task_id, robot_id, dynamo=aws["dynamo"])
        with lock:
            results.append((robot_id, won))

    threads = [threading.Thread(target=attempt_claim, args=(f"robot-{i}",)) for i in range(20)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    winners = [r for r, won in results if won]
    assert len(winners) == 1, f"expected exactly one winner, got {winners}"

    task_item = service._tasks_table(aws["dynamo"]).get_item(Key={"task_id": task_id})["Item"]
    assert task_item["status"] == "ASSIGNED"
    assert task_item["assigned_robot_id"] == winners[0]


def test_repeated_failures_are_capped_by_max_attempts_convention(aws):
    task_id = service.create_task({"pick_location": "F4"}, dynamo=aws["dynamo"], sqs=aws["sqs"])
    claimed = service.claim_task("robot-1", dynamo=aws["dynamo"], sqs=aws["sqs"])

    attempts = 0
    for i in range(service.MAX_ATTEMPTS):
        attempts = service.fail_task(task_id, "robot-1", claimed["receipt_handle"], dynamo=aws["dynamo"], sqs=aws["sqs"])
        if i < service.MAX_ATTEMPTS - 1:
            claimed = service.claim_task("robot-1", dynamo=aws["dynamo"], sqs=aws["sqs"])

    assert attempts == service.MAX_ATTEMPTS
