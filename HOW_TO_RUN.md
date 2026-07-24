# How to Run This Project

## Local development (no AWS account needed)

### 1. Navigate to the project folder

```bash
cd "/Users/kanchanamala/Resume COOP/fleet-task-allocator"
```

### 2. Install dependencies

```bash
pip install -r requirements-dev.txt
```

### 3. Run the test suite

```bash
python3 -m pytest -v
```

Expect: `7 passed`. This includes the key correctness test —
`test_concurrent_claims_never_double_assign_the_same_task` — which fires 20
threads at the same task simultaneously and asserts exactly one wins.

### 4. Run the fleet simulation demo

```bash
python3 -m src.demo --tasks 30 --robots 5 --fail-rate 0.15
```

This spins up 5 concurrent "robot" threads pulling from a shared (locally
mocked) task queue, occasionally simulating a failure, and prints a summary:

```
30 tasks, 5 concurrent robots, 15% simulated failure rate
Completed:        30
Failed attempts:  5
Exhausted (DLQ-bound after 3 attempts): 0
Elapsed:          0.43s
```

Try a higher failure rate to see tasks actually exhaust their retries and
become DLQ-bound:

```bash
python3 -m src.demo --tasks 30 --robots 5 --fail-rate 0.6
```

## Deploying for real (requires an AWS account)

This part needs an actual AWS account — sign up at https://aws.amazon.com/free
if you don't have one (requires your own payment/identity info, so this step
can't be automated for you).

### 1. Install the AWS SAM CLI

```bash
brew install aws-sam-cli
```

### 2. Configure your AWS credentials

```bash
aws configure
```

You'll need an Access Key ID + Secret Access Key from IAM (see the README's
account setup note, or your account's IAM console — create a user, attach
`AdministratorAccess` for this small personal project, generate an access key).

### 3. Build and deploy

```bash
cd infra
sam build
sam deploy --guided
```

`sam deploy --guided` will ask a few questions the first time (stack name,
region, confirm changes) and then remembers them for future `sam deploy` runs.

### 4. Run the demo against the real deployment

Once deployed, note the table/queue names SAM created (visible in the deploy
output or the AWS Console), export them as environment variables to match,
then run:

```bash
python3 -m src.demo --real --tasks 30 --robots 5 --fail-rate 0.15
```

### 5. Tear it down (avoid any ongoing charges)

```bash
sam delete
```
