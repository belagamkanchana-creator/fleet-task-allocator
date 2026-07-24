# Fleet Task Allocation Service

A distributed, fault-tolerant task-allocation backend for a fleet of warehouse
robots — the coordination layer above single-robot navigation: robots request
work from a shared queue, the system guarantees no two robots are ever
assigned the same task even under concurrent/duplicate requests, and failed
tasks are automatically retried and eventually routed to a dead-letter queue
instead of stalling the whole system.

Built as an AWS Lambda + API Gateway + DynamoDB + SQS service, defined as
infrastructure-as-code (AWS SAM), fully testable locally against a mocked AWS
backend (`moto`) with no AWS account required to develop against.

## Why this project

Complements a separate 2D robot path-planning + perception simulator by
covering the other half of what a robotics-adjacent SDE role actually
involves: cloud-native, distributed, fault-tolerant backend systems — not
just single-robot algorithms.

| What the job actually asks for | Where it's covered here |
|---|---|
| Cloud-native architectures / microservices in a distributed environment | Lambda + API Gateway + DynamoDB + SQS, defined via `infra/template.yaml` (AWS SAM) |
| Build and maintain resilient, fault-tolerant distributed systems | DynamoDB conditional writes prevent double-assignment; SQS redrive policy + dead-letter queue handle repeated task failures |
| Clean, maintainable code / best practices | Business logic (`src/service.py`) is fully decoupled from the Lambda entry points (`src/lambda_handlers.py`), so it's testable without any AWS-specific scaffolding |
| Operational excellence / monitoring & troubleshooting production issues | Failed-task tracking with attempt counts, and a DLQ specifically so failures are inspectable, not silently dropped |

## How it works

```
Robot  ──POST /tasks/claim──▶  ClaimTaskFunction (Lambda)
                                     │
                          receives 1 message from SQS task queue
                                     │
                    conditional DynamoDB write: PENDING → ASSIGNED
                    (only succeeds if task is still PENDING —
                     this is what prevents double-assignment)
                                     │
                             returns task + receipt handle
                                     ▼
Robot does the work, then either:
  • POST /tasks/complete  → marks COMPLETED, deletes SQS message
  • POST /tasks/fail      → increments attempt count, resets message
                             visibility to 0 for immediate retry;
                             after 3 failed receives, SQS's own
                             redrive policy moves the message to the
                             dead-letter queue automatically
```

The core correctness guarantee — **no task is ever assigned to two robots at
once** — is enforced by a DynamoDB `ConditionExpression` on the status field,
not by application-level locking. This matters because SQS is *at-least-once*
delivery: the same message can, in rare cases, be delivered more than once.
`tests/test_service.py::test_concurrent_claims_never_double_assign_the_same_task`
proves this directly: 20 threads race to claim the same task simultaneously,
and the test asserts exactly one wins.

## Run it (no AWS account needed)

```bash
pip install -r requirements-dev.txt
python -m pytest -v                                    # 7 tests, all logic mocked via moto
python -m src.demo --tasks 30 --robots 5 --fail-rate 0.15   # simulated fleet run
```

See [HOW_TO_RUN.md](HOW_TO_RUN.md) for full details, including how to deploy
the real thing to AWS once you have an account.

## Repo layout

```
fleet-task-allocator/
├── src/
│   ├── db.py               # DynamoDB table access
│   ├── queue.py             # SQS queue + dead-letter queue setup
│   ├── service.py           # core logic: create/claim/complete/fail task
│   ├── lambda_handlers.py   # thin AWS Lambda entry points
│   └── demo.py              # runnable multi-robot simulation
├── infra/
│   └── template.yaml         # AWS SAM infrastructure-as-code
├── tests/
│   ├── conftest.py           # moto fixtures (mocked DynamoDB + SQS)
│   └── test_service.py       # 7 tests incl. the concurrency guarantee
├── requirements.txt           # runtime deps (boto3)
└── requirements-dev.txt       # + moto, pytest, for local dev/testing
```

## Honest scope

This has been built and tested entirely against `moto` (a local AWS mock) —
no AWS account was required to develop or verify it. Real deployment (`sam
deploy`) requires an actual AWS account, which is a separate step covered in
HOW_TO_RUN.md once available.
