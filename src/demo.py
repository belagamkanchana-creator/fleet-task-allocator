"""Runnable fleet simulation: creates a batch of tasks, spins up several
concurrent 'robot' worker threads that claim/complete tasks (with a chance of
simulated failure to exercise the retry/DLQ path), and prints a summary.

By default runs against a fully local moto-mocked AWS backend — no account or
credentials needed. Pass --real to run against actually-deployed AWS
resources instead (after `sam deploy`, with AWS credentials configured).
"""
import argparse
import random
import threading
import time

from src import service


def robot_worker(robot_id, dynamo, sqs, stats, stats_lock, fail_rate, stop_event):
    while not stop_event.is_set():
        task = service.claim_task(robot_id, dynamo=dynamo, sqs=sqs)
        if task is None:
            time.sleep(0.05)
            if stop_event.is_set():
                return
            continue

        time.sleep(random.uniform(0.01, 0.05))  # simulate travel/pick time

        if random.random() < fail_rate:
            attempts = service.fail_task(task["task_id"], robot_id, task["receipt_handle"], dynamo=dynamo, sqs=sqs)
            with stats_lock:
                stats["failures"] += 1
                if attempts >= service.MAX_ATTEMPTS:
                    stats["exhausted"] += 1
        else:
            service.complete_task(task["task_id"], robot_id, task["receipt_handle"], dynamo=dynamo, sqs=sqs)
            with stats_lock:
                stats["completed"] += 1


def run_demo(num_tasks=30, num_robots=5, fail_rate=0.15, dynamo=None, sqs=None):
    task_ids = [service.create_task({"pick_location": f"loc-{i}"}, dynamo=dynamo, sqs=sqs) for i in range(num_tasks)]

    stats = {"completed": 0, "failures": 0, "exhausted": 0}
    stats_lock = threading.Lock()
    stop_event = threading.Event()

    threads = [
        threading.Thread(target=robot_worker, args=(f"robot-{i}", dynamo, sqs, stats, stats_lock, fail_rate, stop_event))
        for i in range(num_robots)
    ]
    start = time.time()
    for t in threads:
        t.start()

    # Run until every task has reached a terminal state (COMPLETED, or PENDING
    # forever because it's exhausted retries) or a safety timeout trips.
    deadline = start + 15
    tasks_table = service._tasks_table(dynamo)
    while time.time() < deadline:
        items = [tasks_table.get_item(Key={"task_id": tid}).get("Item") for tid in task_ids]
        done = all(
            item["status"] == "COMPLETED" or item["attempts"] >= service.MAX_ATTEMPTS
            for item in items if item is not None
        )
        if done:
            break
        time.sleep(0.1)

    stop_event.set()
    for t in threads:
        t.join(timeout=2)

    elapsed = time.time() - start
    print(f"\n{num_tasks} tasks, {num_robots} concurrent robots, {fail_rate:.0%} simulated failure rate")
    print(f"Completed:        {stats['completed']}")
    print(f"Failed attempts:  {stats['failures']}")
    print(f"Exhausted (DLQ-bound after {service.MAX_ATTEMPTS} attempts): {stats['exhausted']}")
    print(f"Elapsed:          {elapsed:.2f}s")
    return stats


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--tasks", type=int, default=30)
    parser.add_argument("--robots", type=int, default=5)
    parser.add_argument("--fail-rate", type=float, default=0.15)
    parser.add_argument("--real", action="store_true", help="run against real deployed AWS resources instead of a local mock")
    args = parser.parse_args()

    if args.real:
        from src.db import dynamo_resource
        from src.queue import sqs_client
        run_demo(args.tasks, args.robots, args.fail_rate, dynamo=dynamo_resource(), sqs=sqs_client())
    else:
        from moto import mock_aws

        with mock_aws():
            import os
            os.environ.setdefault("AWS_ACCESS_KEY_ID", "testing")
            os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "testing")
            os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")

            from src.db import create_tables, dynamo_resource
            from src.queue import create_queues, sqs_client

            dynamo = create_tables()
            sqs_c = sqs_client()
            create_queues(sqs_c, visibility_timeout=5)
            run_demo(args.tasks, args.robots, args.fail_rate, dynamo=dynamo, sqs=sqs_c)
