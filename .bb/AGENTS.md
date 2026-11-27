# message-relay project brief

## Memory

Your memory is OptMem:
- The tool is `~/.optmem/message-relay/memo`
- Your memories are in `~/.optmem/message-relay/memory`

Run `~/.optmem/message-relay/memo wake` before repository work and follow its output. Record durable decisions and hard-won facts with `~/.optmem/message-relay/memo note "<one line>"`. Subagents do not run memo.

## Product

message-relay is a small CPaaS-style messaging API. Clients create messages idempotently; a simulated carrier produces delivery receipts; status events are delivered to customer webhook endpoints through a transactional outbox. The project exists to prove correctness and measure the outbox design against synchronous webhook delivery.

## Standing decisions

- Java 21, Spring Boot 3, Postgres, Flyway, JUnit 5, Testcontainers.
- Real AWS only for measured runs Dhiyaan approves (two on 2026-11-27, $0.45 together): Terraform `aws` workspace, every resource tagged `Project=message-relay`, a $5 total hard cap, full teardown verified afterwards. Otherwise Terraform targets LocalStack only.
- Never print, log, or commit secrets. Committed files must not contain personal absolute paths or hostnames.
- Keep the repository public-safe: use local example credentials only.
- Prefer measured claims. Every README performance or correctness number must come from a committed file under `experiments/results/`.

## Verify

- Install or select a user-space Java 21 and Maven; do not install system packages.
- Run `mvn verify` for the repository gate. Integration tests use Testcontainers and require Docker.
- Run `docker compose config` before changing Compose wiring.
- Keep local measurement processes inside the checkout or user-space tool directories and shut them down afterward.

## Skills

- Tests added or changed: run `test-audit`.
- Bugs or regressions: run `diagnosing-bugs` first.
- Interface or README copy users read: run `better-writing` before final review.
