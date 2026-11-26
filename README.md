# message-relay

message-relay is a small CPaaS-style messaging API. Clients create messages with idempotency keys, a simulated carrier produces delivery receipts, and status events are delivered to customer webhook endpoints through a transactional outbox.

The project compares reliable asynchronous webhook delivery with the naive alternative of calling webhooks in the API request thread. Measured results will be committed under `experiments/results/`; README performance claims are generated from those files rather than estimates.

## Run locally

Requirements: Docker, Java 21, and Maven.

```sh
docker compose up postgres
mvn spring-boot:run
```

Or build and run both services:

```sh
docker compose up --build
```

The API listens on port 18080 by default and Postgres is exposed on port 15432.

## API sketch

- `POST /accounts` creates an account.
- `POST /accounts/{accountId}/webhook-endpoints` registers a webhook receiver.
- `POST /messages` with an `Idempotency-Key` header creates a message.
- `GET /messages/{messageId}` returns the current message state.
- `GET /admin/dead-letters` lists exhausted webhook events.
- `POST /admin/dead-letters/{id}/replay` replays a dead-letter event.

Webhook requests include an event ID, timestamp, and HMAC-SHA256 signature so receivers can deduplicate and authenticate deliveries.

## Verification

```sh
mvn verify
docker compose config
```

Integration tests use Testcontainers and require a working Docker daemon.
