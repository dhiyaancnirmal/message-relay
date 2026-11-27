# message-relay

message-relay is a CPaaS-style messaging API built to answer a concrete reliability question: **what changes when webhook delivery is durable instead of synchronous?**

Clients create messages through an idempotent API. A simulated carrier advances message status, and the service writes webhook events to a PostgreSQL transactional outbox in the same database transaction as the state change. Dispatcher workers claim pending events with `FOR UPDATE SKIP LOCKED`, sign each webhook with HMAC-SHA256, retry failures with exponential backoff and jitter, isolate repeatedly failing endpoints with a circuit breaker, move exhausted events to dead letters, and support replay without changing the event ID.

The repository includes the harness used to measure crash recovery, API latency/throughput, and delivery behavior during endpoint outages. The numbers below come from committed JSON files under `experiments/results/`; they are measurements from one shared local Linux host and, in [one run on AWS](#one-run-on-aws), from one EC2 instance. They are not production-service claims.

## Results

Measurement host: AMD Ryzen 3 3200G, 4 logical cores, 13.6 GiB RAM, Linux x86_64, Docker 26.1.5, Java 21.0.13. The exact hardware context is embedded in each results file.

### Crash correctness

Experiment: 50 forced `SIGKILL` crashes. Each cycle posted 8 messages while the dispatcher was actively delivering webhooks, waited until the receiver observed in-flight delivery, killed the application process, and restarted it. The receiver delayed responses by 50 ms so crashes could interrupt real delivery attempts.

| Metric | Measured value |
| --- | ---: |
| Accepted messages | 400 |
| Forced crashes | 50 |
| Lost messages | **0** |
| Valid signed webhook deliveries observed | 484 |
| Unique event IDs observed | 400 |
| Duplicate deliveries before receiver dedupe | **84** |
| Duplicate messages after receiver event-ID dedupe | **0** |
| Invalid signatures on complete webhook payloads | 0 |
| Final outbox state | 400 delivered, 0 pending, 0 processing, 0 dead |
| Runtime | 355.919 s |

Source: [experiments/results/crash-correctness.json](experiments/results/crash-correctness.json). One truncated partial request body was observed after a process was killed mid-flight; it had no complete event payload or valid signature and was not counted as a webhook delivery.

The duplicate count is expected at-least-once behavior: a process can crash after the receiver logs a webhook but before the dispatcher commits the delivery state. Event IDs make those duplicates safe for a receiver that deduplicates.

### `POST /messages`: outbox vs synchronous delivery

Experiment: k6 v1.8.3, 12 virtual users, 5 s warmup, 20 s measured run, fresh database per mode, and a webhook receiver delay of 30 ms. In `naive` mode the POST request thread synchronously calls the webhook endpoint. In `outbox` mode the request transactionally writes the message and outbox row, then returns.

| Mode | Requests | Throughput | p50 latency | p99 latency | Failed request rate | k6 check success |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Transactional outbox | 9,385 | **469.029 req/s** | **23.919 ms** | **51.816 ms** | 0 | 100% |
| Synchronous/naive | 5,674 | 283.199 req/s | 40.883 ms | 60.736 ms | 0 | 100% |

The outbox mode sustained **1.656x** the throughput and reduced p50 latency by a factor of **1.709** compared with synchronous delivery. Source: [experiments/results/performance-post-messages.json](experiments/results/performance-post-messages.json), with raw k6 summaries at [outbox](experiments/results/performance-k6-outbox-summary.json) and [naive](experiments/results/performance-k6-naive-summary.json).

### Failing endpoints and circuit breakers

Experiment: 60 messages fanned out to 10 endpoints. Either 10% or 30% of endpoints failed fast or timed out for a fixed outage and then recovered. The same scenario ran with the per-endpoint circuit breaker enabled and disabled.

| Scenario | Endpoint attempts | Attempt success | Events eventually delivered | Healthy-endpoint p50 | Healthy-endpoint p99 | Dead letters |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 10% failing, breaker on | 607 | **98.8%** | **600/600** | **1,330.232 ms** | **1,767.393 ms** | 0 |
| 10% failing, breaker off | 637 | 94.0% | 599/600 | 3,188.327 ms | 3,538.790 ms | 1 |
| 30% failing, breaker on | 617 | **97.2%** | **600/600** | **1,887.616 ms** | **3,474.315 ms** | 0 |
| 30% failing, breaker off | 665 | 89.9% | 598/600 | 3,483.556 ms | 3,926.895 ms | 2 |

With 10% failing endpoints, the circuit breaker reduced healthy-endpoint p50 time-to-deliver by **58.278%** and p99 by **50.057%**. With 30% failing endpoints, the reductions were **45.814%** at p50 and **11.525%** at p99. Source: [experiments/results/failure-endpoints.json](experiments/results/failure-endpoints.json).

The important distinction is not only eventual delivery. Retries eventually recovered most traffic in both modes, but the open circuit stopped the dispatcher from repeatedly spending worker time and timeout budget on endpoints already known to be failing. In these runs, that also prevented dead letters during the measured recovery window.

### Terraform validation

In its default workspace, Terraform targets LocalStack. Validation and apply succeeded against a localhost-only endpoint, creating 5 resources: an SQS webhook-events queue, an SQS dead-letter queue, an IAM role, an IAM policy, and a role-policy attachment. Evidence: [experiments/results/terraform-localstack.json](experiments/results/terraform-localstack.json).

### One run on AWS

On 2026-11-27 the service ran once on real AWS in us-east-1, then was torn down. Terraform's `aws` workspace created the two SQS queues, the IAM role, queue policy and instance profile, and one c7a.xlarge instance (AMD EPYC 9R14, 4 vCPUs, 7.6 GiB, Amazon Linux 2023, Java 21.0.13.1). The app, PostgreSQL in Docker, the webhook receiver and k6 all ran on that instance, with the same parameters as the local runs. [`experiments/run_aws_suite.sh`](experiments/run_aws_suite.sh) ran each experiment twice, once per outbox transport. In the SQS runs, the app reached the queue with the instance role's credentials. The suite ran from 18:02 to 18:14 UTC. `terraform destroy` removed all 9 resources at 19:06 UTC, and the [teardown check](experiments/results/aws-2026-11-27/teardown-check.txt) found no instances, volumes, Elastic IPs, security groups, key pairs, queues or IAM entities left. Estimated cost: $0.25 at list prices. Timeline and cost: [run.json](experiments/results/aws-2026-11-27/run.json).

Crash correctness, 50 forced `SIGKILL` crashes, 8 messages per cycle:

| Host and transport | Accepted | Lost | Deliveries observed | Duplicates before dedupe | Duplicates after dedupe | Final outbox state | Runtime |
| --- | ---: | ---: | ---: | ---: | ---: | --- | ---: |
| Local, database | 400 | **0** | 484 | 84 | **0** | 400 delivered | 355.919 s |
| AWS, database | 400 | **0** | 495 | 95 | **0** | 400 delivered | 256.542 s |
| AWS, SQS | 400 | **0** | 494 | 94 | **0** | 400 delivered | 288.519 s |

The SQS crash run used a 5 s visibility timeout and a 15 s published-stale timeout. Repeated kills interrupted some messages 5 times, so SQS moved 23 of them to the dead-letter queue. Nothing consumes that queue, so those events reached the receiver because the relay republished rows that stayed `PUBLISHED` past the 15 s timeout. No message was lost, and the main queue was empty after the run. Sources: [database](experiments/results/aws-2026-11-27/database/crash-correctness.json), [SQS](experiments/results/aws-2026-11-27/sqs/crash-correctness.json), [queue depth](experiments/results/aws-2026-11-27/sqs/queue-depth.jsonl).

`POST /messages`, k6 with 12 virtual users, 5 s warmup and 20 s measured, with a 30 ms receiver delay:

| Host and transport | Outbox throughput | Outbox p50 | Outbox p99 | Naive throughput | Naive p50 | Naive p99 | Outbox/naive throughput |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Local, database | 469.029 req/s | 23.919 ms | 51.816 ms | 283.199 req/s | 40.883 ms | 60.736 ms | 1.656x |
| AWS, database | **1,011.295 req/s** | **9.144 ms** | 44.476 ms | 304.470 req/s | 36.578 ms | 54.160 ms | **3.321x** |
| AWS, SQS | 641.132 req/s | 15.623 ms | 57.370 ms | 306.643 req/s | 36.374 ms | 58.408 ms | 2.091x |

Every run had a failed request rate of 0. The naive rows don't use the outbox, so they show the host difference alone: about 305 req/s on AWS against 283 req/s locally. With SQS, the relay and consumers make network calls on the same 4 vCPUs that serve the API, and outbox POST throughput was 37% lower than with the database transport. k6 measures the POST path only. When the SQS run ended, 13,769 event IDs were still in the queue, so webhook delivery fell behind intake. Delivery throughput was not measured with either transport. Sources: [database](experiments/results/aws-2026-11-27/database/performance-post-messages.json), [SQS](experiments/results/aws-2026-11-27/sqs/performance-post-messages.json).

## Architecture

```text
client
  |
  | POST /messages + Idempotency-Key
  v
Spring Boot API ---- token-bucket rate limiter
  |
  | transaction:
  |   message row
  |   status transition
  |   outbox event rows
  v
PostgreSQL
  ^
  | SELECT ... FOR UPDATE SKIP LOCKED
  |
dispatcher workers ---- circuit breaker state
  |
  | HMAC-SHA256 signed webhook + timestamp + stable event ID
  v
customer webhook endpoint
  |
  + success -> mark DELIVERED
  + failure -> backoff/jitter retry
  + exhausted -> dead-letter table -> operator replay
```

Key design decisions:

- **Idempotency is a database contract.** The `(account_id, idempotency_key)` pair is unique. Replaying the same key and request body returns the original message. Reusing the key with a different body returns `409 Conflict`.
- **State and outbox writes are atomic.** The API does not publish directly after commit, so a crash cannot create a committed message without its webhook event.
- **Competing consumers are safe.** Dispatcher workers claim rows using PostgreSQL row locks with `FOR UPDATE SKIP LOCKED`, so workers do not process the same row concurrently.
- **SQS is an optional transport, not the source of truth.** With `message-relay.outbox.transport=sqs`, relay workers claim outbox rows, publish their event IDs to SQS, and mark them `PUBLISHED`. SQS consumers load each event from PostgreSQL, deliver it, record the outcome, and only then delete the SQS message. Retries, dead letters and replay stay in PostgreSQL. A crash before the delete makes SQS redeliver the message after its visibility timeout. A crash before the `PUBLISHED` mark makes the relay publish the event again once the claim goes stale. Either way delivery stays at least once. SQS moves a message that is received 5 times without being deleted to the dead-letter queue, and the relay republishes any row left `PUBLISHED` longer than `published-stale-timeout` (5 minutes by default).
- **Delivery is at least once.** A crash after receiver processing but before the delivery commit can produce a duplicate. Stable event IDs make dedupe possible.
- **Webhooks are signed.** Receivers use the timestamp and HMAC-SHA256 signature to authenticate the exact request body and reject replayed or tampered payloads.
- **Failures are isolated.** Exponential backoff with jitter spaces retries. Per-endpoint circuit breakers stop known-bad endpoints from consuming shared worker capacity.
- **Dead letters are explicit.** Exhausted events retain the signed payload, endpoint, error, and attempt count. Replay requeues the same event ID rather than minting a new one.

## API sketch

- `POST /accounts` creates an account.
- `POST /accounts/{accountId}/webhook-endpoints` registers a webhook receiver and returns its signing secret.
- `POST /messages` with an `Idempotency-Key` header creates a message.
- `GET /messages/{messageId}` returns current message state.
- `GET /admin/outbox-stats` returns pending, processing, delivered, and dead counts.
- `GET /admin/dead-letters` lists exhausted webhook events.
- `POST /admin/dead-letters/{id}/replay` requeues a dead-letter event.

Webhook headers include `X-MessageRelay-Event-Id`, `X-MessageRelay-Timestamp`, and `X-MessageRelay-Signature`.

## Run locally

Requirements: Docker, Java 21, and Maven.

```sh
docker compose up postgres
mvn spring-boot:run
```

The API listens on port 18080 and Postgres on port 15432. To run the containerized application:

```sh
docker compose up --build
```

Run tests:

```sh
mvn verify
docker compose config
```

Integration tests use Testcontainers and require a working Docker daemon. `SqsOutboxDeliveryIntegrationTest` runs the SQS transport against LocalStack.

To deliver through SQS, set the transport and queue. The AWS SDK default chains supply credentials and region (for example an EC2 instance role); `MESSAGERELAY_OUTBOX_SQS_ENDPOINT` points the client at LocalStack instead.

```sh
MESSAGERELAY_OUTBOX_TRANSPORT=sqs \
MESSAGERELAY_OUTBOX_SQS_QUEUEURL=<webhook_events_queue_url from terraform output> \
mvn spring-boot:run
```

## Reproduce the measurements

The harness creates short-lived PostgreSQL containers and local webhook receivers. It does not need cloud credentials or external services.

```sh
mvn -DskipTests package
python3 experiments/run_crash_experiment.py --crashes 50 --messages-per-cycle 8
python3 experiments/run_performance_experiment.py --duration 20s --warmup 5s --vus 12 --receiver-delay-ms 30
python3 experiments/run_failure_experiment.py --messages 60 --endpoints 10
```

Scripts write stable top-level summaries in `experiments/results/` and verbose receiver/application logs in `experiments/results/raw/`. Raw artifacts for the published runs are committed; new experiment output is ignored unless explicitly added.

To keep a run's output apart from the committed results, set `MESSAGE_RELAY_RESULTS_DIR` to a directory relative to the repository root, such as `experiments/results/aws-2026-11-27`. With `MESSAGERELAY_OUTBOX_TRANSPORT=sqs` and the SQS variables above, the crash and performance scripts run the app on the SQS transport. Each results file records the transport.

Validate the Terraform configuration against LocalStack:

```sh
docker compose --profile localstack up -d localstack
terraform -chdir=terraform init
terraform -chdir=terraform validate
terraform -chdir=terraform apply
terraform -chdir=terraform output
docker compose --profile localstack down
```

In the default workspace, variable validation restricts the provider endpoint to localhost, so it cannot reach real AWS by accident. Only the `aws` workspace uses real AWS endpoints and the default credential chain, with its own state under `terraform/terraform.tfstate.d/aws/`. With `create_instance=true` it also creates one measurement host: an EC2 instance with the service role attached, a key pair, and a security group that allows SSH from a single /32. Every resource is tagged `Project=message-relay`.

```sh
terraform -chdir=terraform workspace new aws
terraform -chdir=terraform apply -var-file=aws.tfvars \
  -var "ssh_public_key=$(cat <operator key>.pub)" -var "ssh_ingress_cidr=<operator IP>/32"
terraform -chdir=terraform destroy -var-file=aws.tfvars \
  -var "ssh_public_key=$(cat <operator key>.pub)" -var "ssh_ingress_cidr=<operator IP>/32"
```
