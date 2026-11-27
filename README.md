# message-relay

message-relay is a CPaaS-style messaging API built to answer a concrete reliability question: **what changes when webhook delivery is durable instead of synchronous?**

Clients create messages through an idempotent API. A simulated carrier advances message status, and the service writes webhook events to a PostgreSQL transactional outbox in the same database transaction as the state change. Dispatcher workers claim pending events with `FOR UPDATE SKIP LOCKED`, sign each webhook with HMAC-SHA256, retry failures with exponential backoff and jitter, isolate repeatedly failing endpoints with a circuit breaker, move exhausted events to dead letters, and support replay without changing the event ID.

The repository includes the harness used to measure crash recovery, accepted and delivered throughput, accept-to-delivery latency, and delivery behavior during endpoint outages. The numbers below come from committed JSON files under `experiments/results/`. They are measurements from one shared local Linux host and, in [two runs on AWS](#runs-on-aws), from one EC2 instance each. They are not production-service claims.

## Results

Measurement host: AMD Ryzen 3 3200G, 4 logical cores, 13.6 GiB RAM, Linux x86_64, Docker 26.1.5, Java 21.0.13. The exact hardware context is embedded in each results file.

### Crash correctness

Experiment: 50 forced `SIGKILL` crashes. Each cycle posted 8 messages while the dispatcher was actively delivering webhooks, waited until the receiver observed in-flight delivery, killed the application process, and restarted it. The receiver delayed responses by 50 ms so crashes could interrupt real delivery attempts.

| Transport | Accepted | Lost | Deliveries observed | Duplicates before dedupe | Duplicates after dedupe | Invalid signatures | Final outbox state | Final queues: events / DLQ | Runtime |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: |
| Database | 400 | **0** | 531 | 131 | **0** | 0 | 400 delivered | n/a | 354.7 s |
| SQS on LocalStack | 400 | **0** | 525 | 125 | **0** | 0 | 400 delivered | **0 / 0** | 470.0 s |

The SQS run used a 5 s visibility timeout and a 15 s published-stale timeout, so messages interrupted by a kill came back quickly. After it, the harness stopped the app and confirmed both queues empty, as described under [reproduce the measurements](#reproduce-the-measurements). Sources: [database](experiments/results/local-2026-11-27-v2/database/crash-correctness.json), [SQS](experiments/results/local-2026-11-27-v2/sqs/crash-correctness.json).

The duplicates are expected at-least-once behavior. A process can crash after the receiver logs a webhook but before the delivery is recorded. The database dispatcher records each delivery as soon as its webhook returns, so a kill replays only the webhooks in flight at that moment, up to a whole batch of 8 per worker. No event reached the receiver more than twice. Event IDs make those duplicates safe for a receiver that deduplicates. An [earlier run](experiments/results/crash-correctness.json), with one webhook in flight per worker, saw 84 duplicates.

The database rows here were measured before the change that records each delivery on its own was committed, so their result files name the parent commit, `1151ef7`.

### Accepted vs delivered: outbox vs synchronous delivery

Experiment: k6 v1.8.3, 12 virtual users, 5 s warmup, 20 s measured run, fresh database per mode, and a webhook receiver delay of 30 ms. In `naive` mode the POST request thread synchronously calls the webhook endpoint. In `outbox` mode the request transactionally writes the message and outbox row, then returns, and delivery happens in the background. The database transport runs 8 dispatcher workers with up to 16 webhooks in flight each; the SQS consumers keep up to 64 in flight.

The harness measures delivery end to end, not just accepts. The receiver logs each webhook's arrival time and the event's creation time. A sampler records the outbox backlog (pending, processing and published rows) and the SQS queue depth every second. After the load stops, the harness waits for the backlog to drain. For SQS runs it then stops the app and confirms that both queues stay empty.

| Transport | Mode | Accepted/s | POST p99 | Delivered/s during load | Events delivered | Accept-to-delivery p50 / p99 | Drain after load | Max backlog | Final queues: events / DLQ |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Database | outbox | 312.1 | 75.0 ms | **312.1** | 6,315 / 6,315 | 49 / 103 ms | 0.01 s | 40 | n/a |
| Database | naive | 309.0 | 53.4 ms | 309.0 | 6,257 / 6,257 | 1 / 5 ms | 0 s | 0 | n/a |
| SQS on LocalStack | outbox | 140.8 | 224.2 ms | **140.8** | 2,855 / 2,855 | 154 / 435 ms | 0.02 s | 43 | **0 / 0** |
| SQS on LocalStack | naive | 270.6 | 65.6 ms | 270.6 | 5,472 / 5,472 | 1 / 7 ms | 0 s | 0 | 0 / 0 |

With both transports, outbox delivery kept pace with accepts: every accepted event was delivered during the load or within 0.02 s of its end, and the backlog stayed flat. On this 4-core host the app, PostgreSQL, k6, the receiver and, for SQS, LocalStack all share the CPU. So once the outbox delivers as fast as it accepts, it accepts about as many requests per second as synchronous delivery, not more. LocalStack takes a further share in the SQS rows. Sources: [database](experiments/results/local-2026-11-27-v2/database/performance-post-messages.json) and [SQS](experiments/results/local-2026-11-27-v2/sqs/performance-post-messages.json), with backlog samples and receiver logs under each `raw/` directory.

An earlier run of this harness, before parallel delivery, measured accepts only: 469 req/s for the outbox against 283 req/s naive ([results](experiments/results/performance-post-messages.json)). It did not check whether delivery kept up, and [the first AWS run](#runs-on-aws) showed that it didn't.

### Failing endpoints and circuit breakers

Experiment: 60 messages fanned out to 10 endpoints. Either 10% or 30% of endpoints failed fast or timed out for a fixed outage and then recovered. The same scenario ran with the per-endpoint circuit breaker enabled and disabled. Four dispatcher workers each claimed batches of 20 and delivered a whole batch at once, with a 250 ms webhook timeout.

| Scenario | Endpoint attempts | Attempt success | Events eventually delivered | Healthy-endpoint p50 | Healthy-endpoint p99 | Dead letters |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 10% failing, breaker on | 610 | **98.4%** | **600/600** | **446.7 ms** | **585.6 ms** | 0 |
| 10% failing, breaker off | 812 | 69.7% | 566/600 | 952.0 ms | 1,783.2 ms | 34 |
| 30% failing, breaker on | 628 | **95.5%** | **600/600** | **523.6 ms** | **742.0 ms** | 0 |
| 30% failing, breaker off | 1,038 | 50.3% | 522/600 | 1,769.0 ms | 2,466.3 ms | 78 |

With 10% failing endpoints, the circuit breaker cut healthy-endpoint p50 time-to-deliver by **53.1%** and p99 by **67.2%**. With 30% failing endpoints, the cuts were **70.4%** at p50 and **69.9%** at p99. Source: [failure-endpoints.json](experiments/results/local-2026-11-27-v2/failure/failure-endpoints.json), with receiver and app logs in its `raw/` directory.

Without the breaker, the dispatcher kept retrying endpoints it already knew were failing. Every retry spent a delivery slot and, for timeouts, a full 250 ms. Those retries used up the failing endpoints' attempts before the outage ended, so their events went to dead letters (34 and 78), where they wait for a replay. With the breaker on, the open circuit held those events until the endpoint recovered, and every event was delivered.

An [earlier run](experiments/results/failure-endpoints.json), with one webhook in flight per worker, showed the same pattern at slower delivery times.

### Terraform validation

In its default workspace, Terraform targets LocalStack. Validation and apply succeeded against a localhost-only endpoint, creating 5 resources: an SQS webhook-events queue, an SQS dead-letter queue, an IAM role, an IAM policy, and a role-policy attachment. Evidence: [experiments/results/terraform-localstack.json](experiments/results/terraform-localstack.json).

### Runs on AWS

On 2026-11-27 the service ran three times on real AWS in us-east-1. Each time, Terraform's `aws` workspace created the two SQS queues, the IAM role, queue policy and instance profile, and one c7a.xlarge instance (AMD EPYC 9R14, 4 vCPUs, 7.6 GiB, Amazon Linux 2023, Java 21.0.13.1). The app, PostgreSQL in Docker, the webhook receiver and k6 all ran on that instance, with the same parameters as the local runs. In the SQS runs, the app reached the queues with the instance role's credentials. After each run, `terraform destroy` removed all 9 resources, and a teardown check found no instances, volumes, Elastic IPs, security groups, key pairs, queues or IAM entities left ([first](experiments/results/aws-2026-11-27/teardown-check.txt), [second](experiments/results/aws-2026-11-27-v2/teardown-check.txt), [third](experiments/results/aws-2026-11-27-v3/teardown-check.txt)). Estimated cost at list prices: $0.25, $0.20 and $0.03, about $0.48 in all ([first](experiments/results/aws-2026-11-27/run.json), [second](experiments/results/aws-2026-11-27-v2/run.json), [third](experiments/results/aws-2026-11-27-v3/run.json)).

The first run measured accepts only. When its SQS run ended, 13,769 events were still queued, so delivery had fallen behind ([results](experiments/results/aws-2026-11-27)). The second run, from 19:54 to 20:50 UTC, measured delivery end to end. Its first pass showed the database transport also falling behind at 12 VUs, so the cause was profiled and fixed on the same instance (see below). The second run's [run.json](experiments/results/aws-2026-11-27-v2/run.json) indexes every pass, and its final passes give the SQS rows below. The third run, from 21:43 to 21:51 UTC, measured the database transport again with the final code (`4749e09`) and gives the database rows.

Crash correctness on AWS, 50 forced `SIGKILL` crashes, 8 messages per cycle:

| Transport | Accepted | Lost | Deliveries observed | Duplicates before dedupe | Duplicates after dedupe | Final outbox state | Final queues: events / DLQ | Runtime |
| --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: |
| Database | 400 | **0** | 588 | 188 | **0** | 400 delivered | n/a | 222.3 s |
| SQS | 400 | **0** | 939 | 539 | **0** | 400 delivered | **0 / 0** | 370.5 s |

After the SQS crash run, the harness stopped the app and waited 70 s. The last depth reads of both queues were zero, and a long poll of each returned nothing. That includes the dead-letter queue. Repeated kills pushed 47 messages past 5 receives, so SQS moved them there. The drain removed all 47 and returned the 1 whose event was not yet delivered to the outbox; the other 46 were copies for events already delivered. SQS depth attributes lag behind deletes, so one read during that wait was briefly non-zero; the result file keeps it.

Every kill duplicates the webhooks that reached the receiver but were not yet recorded as delivered, because the receiver logs a webhook before it responds. Parallel delivery widens that window: the first run, with one webhook in flight at a time, saw 95 duplicates. The SQS consumer delivers up to 8 messages of a cycle at once; the most-repeated SQS event reached the receiver 10 times. The database dispatcher delivers a batch of 8 at once but records each delivery as soon as its webhook returns, so a kill replays only the webhooks still in flight; no event reached the receiver more than twice. In the second run, an earlier version recorded a batch's deliveries only once the whole batch finished. Kill after kill landed before one batch of 8 finished, so those 8 events reached the receiver 37 to 51 times each ([results](experiments/results/aws-2026-11-27-v2/database-batched/crash-correctness.json)). Every duplicate carries its event ID, and deduplicating by ID leaves none. Sources: [database](experiments/results/aws-2026-11-27-v3/database/crash-correctness.json), [SQS](experiments/results/aws-2026-11-27-v2/sqs-crash-recheck-2/crash-correctness.json).

Delivery on AWS, with the same k6 load as the local runs (12 virtual users, 20 s measured, 30 ms receiver delay):

| Transport | Mode | Accepted/s | POST p99 | Delivered/s during load | Events delivered | Accept-to-delivery p50 / p99 | Drain after load | Max backlog | Final queues: events / DLQ |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Database | outbox | **653.5** | 42.3 ms | **653.5** | 13,131 / 13,131 | 33 / 86 ms | 0.22 s | 65 | n/a |
| Database | naive | 354.0 | 44.1 ms | 354.0 | 7,112 / 7,112 | <1 / 3 ms | 0 s | 0 | n/a |
| SQS | outbox | 350.2 | 89.8 ms | **350.0** | 7,063 / 7,063 | 96 / 209 ms | 0.25 s | 65 | **0 / 0** |
| SQS | naive | 341.7 | 48.6 ms | 341.7 | 6,867 / 6,867 | <1 / 4 ms | 0 s | 0 | 0 / 0 |

With both transports, delivery kept pace with accepts. The backlog stayed flat, and the last event arrived within 0.25 s of the load ending. With the database transport, the outbox accepted 1.8 times as many requests per second as synchronous delivery and delivered all of them at that rate. With SQS, the relay and consumers make SQS calls on the same 4 vCPUs that serve the API, so outbox accepts matched synchronous delivery (350 against 342 req/s). On this host, the SQS outbox's gain is that a slow or failing endpoint no longer holds up the API request, not extra throughput. Every run had a failed request rate of 0. Sources: [database](experiments/results/aws-2026-11-27-v3/database/performance-post-messages.json), [SQS](experiments/results/aws-2026-11-27-v2/final/sqs/performance-post-messages.json).

**How the database transport stopped falling behind.** In the second run's first pass, the database outbox accepted 687 events/s but delivered only 590/s. The backlog grew to 2,022 and drained 2.1 s after the load stopped ([results](experiments/results/aws-2026-11-27-v2/database/performance-post-messages.json)). A Java Flight Recorder profile showed request threads waiting for one of the 10 pooled database connections while the CPU ran about 93% busy ([summary](experiments/results/aws-2026-11-27-v2/tuning/jfr-summaries/aws-database-12vus-before-batching.txt), [CPU](experiments/results/aws-2026-11-27-v2/tuning/profile-scratch/top.txt)). Each delivered event cost two connection checkouts and three statements: an endpoint lookup, then a select and an update. A larger pool widened the gap, because it gave request threads even more of the CPU: with 40 connections, 768 events/s were accepted and 607/s delivered ([results](experiments/results/aws-2026-11-27-v2/tuning/pool-scratch)). The dispatcher then loaded a batch's endpoints with one query and recorded the batch's deliveries with one update. That raised delivery to 731 events/s, but the faster API then accepted 938/s ([results](experiments/results/aws-2026-11-27-v2/database-batched/performance-post-messages.json)). With 8 dispatcher workers instead of 4, delivery got enough of the CPU to keep up: 698.7 events/s accepted and 698.7/s delivered ([worker runs](experiments/results/aws-2026-11-27-v2/tuning/worker-scratch), [results](experiments/results/aws-2026-11-27-v2/final/database/performance-post-messages.json)). Batch recording caused the crash replays described above, so the final dispatcher keeps the one endpoint query per batch but records each delivery with its own single update, which loads no row and only changes a row the worker still holds. That costs one statement per event instead of one per batch. In the third run it still kept pace, as the table above shows. The outbox accepted 653.5 requests/s, 6% fewer than with batch recording.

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
- **SQS is an optional transport, not the source of truth.** With `message-relay.outbox.transport=sqs`, relay workers claim outbox rows, publish their event IDs to SQS, and mark them `PUBLISHED`. SQS consumers load each event from PostgreSQL, deliver it, record the outcome, and only then delete the SQS message. Retries, dead letters and replay stay in PostgreSQL. A crash before the delete makes SQS redeliver the message after its visibility timeout. A crash before the `PUBLISHED` mark makes the relay publish the event again once the claim goes stale. Either way delivery stays at least once. SQS moves a message that is received 5 times without being deleted to the dead-letter queue. A drain reads that queue and returns each row still `PUBLISHED` to `PENDING`, so the relay publishes it again and the dead-letter queue empties. As a backstop, the relay also republishes any row left `PUBLISHED` longer than `published-stale-timeout` (5 minutes by default).
- **Delivery runs in parallel and stays bounded.** Each SQS consumer asks for up to 10 messages per long poll, but never more than its free delivery slots (`max-in-flight`). It delivers them on virtual threads and deletes the delivered ones with one batch call. The app refuses to start unless the visibility timeout is at least 4 webhook timeouts, so a message can't reappear while its delivery is still running. With the database transport, each dispatcher worker delivers its claimed batch with up to `delivery-concurrency` webhooks in flight. It loads the batch's endpoints with one query and records each delivery with one guarded update as soon as its webhook returns, so delivery's database cost stays small next to the API's and a crash replays only webhooks still in flight. The app refuses to start unless `stale-claim-timeout` is at least twice the slowest possible batch, so another worker can't reclaim rows while their batch is still being delivered.
- **Delivery is at least once.** A crash after receiver processing but before the delivery commit can produce a duplicate. Stable event IDs make dedupe possible.
- **Webhooks are signed.** Receivers use the timestamp and HMAC-SHA256 signature to authenticate the exact request body and reject replayed or tampered payloads.
- **Failures are isolated.** Exponential backoff with jitter spaces retries. Per-endpoint circuit breakers stop known-bad endpoints from consuming shared worker capacity.
- **Dead letters are explicit.** Exhausted events retain the signed payload, endpoint, error, and attempt count. Replay requeues the same event ID rather than minting a new one.

## API sketch

- `POST /accounts` creates an account.
- `POST /accounts/{accountId}/webhook-endpoints` registers a webhook receiver and returns its signing secret.
- `POST /messages` with an `Idempotency-Key` header creates a message.
- `GET /messages/{messageId}` returns current message state.
- `GET /admin/outbox-stats` returns pending, processing, published, delivered, and dead counts.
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

To deliver through SQS, set the transport and queues. The AWS SDK default chains supply credentials and region (for example an EC2 instance role); `MESSAGERELAY_OUTBOX_SQS_ENDPOINT` points the client at LocalStack instead. With a dead-letter queue URL set, the app also drains that queue back into the outbox.

```sh
MESSAGERELAY_OUTBOX_TRANSPORT=sqs \
MESSAGERELAY_OUTBOX_SQS_QUEUEURL=<webhook_events_queue_url from terraform output> \
MESSAGERELAY_OUTBOX_SQS_DEADLETTERQUEUEURL=<webhook_dead_letter_queue_url from terraform output> \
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

Scripts write stable top-level summaries in `experiments/results/` and verbose receiver/application logs in `experiments/results/raw/`. Raw artifacts for the published runs are committed; new experiment output is ignored unless explicitly added. In `aws-2026-11-27-v2`, the receiver logs are gzipped.

With the SQS transport, the crash and performance scripts finish by stopping the app and confirming that both queues stay empty. They wait 70 s, longer than the dead-letter queue's 30 s visibility timeout and the lag of SQS depth attributes. Then they require the last depth reads to be zero and a long poll of each queue to return nothing. A crash run whose queues are not empty exits non-zero.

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
