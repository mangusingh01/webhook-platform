# Reliable webhook delivery

Java 21 / Spring Boot / PostgreSQL portfolio project for Mangu Singh. Accepts JSON events durably, dispatches signed HTTP webhooks, and retains every delivery attempt. A single deployable service contains an API and a bounded worker; PostgreSQL is the durable queue.

## Run

Requires Docker with Compose. Ports 8080, 9090, and 54329 must be free.

```sh
docker compose up -d --build
curl --fail http://localhost:8080/actuator/health
python3 demo/benchmark.py --output work/benchmark.json
```

The first image build downloads Java/Maven dependencies. Wait for health to return `UP` before running the benchmark. The demo creates a healthy customer, a customer returning 503, and a customer taking three seconds to respond. After five seconds of admitted backlog, it recovers the latter two and waits for all deliveries to drain. It also runs a healthy-only baseline. Each invocation uses fresh customer IDs; it preserves earlier delivery history.

```sh
# Stop services; keep accepted events and history.
docker compose down
# Optional, destructive reset of THIS project's database:
docker compose down -v
```

For host development (Java 21 and Maven 3.9+):

```sh
docker compose up -d db
mvn verify
mvn spring-boot:run
# In another terminal:
python3 demo/receivers.py
python3 demo/benchmark.py --target http://localhost:9090
```

On macOS, select Java 21 with `export JAVA_HOME=$(/usr/libexec/java_home -v 21)`. Tests start an isolated PostgreSQL Testcontainer; they never clear the Compose database. `mvn verify` includes concurrency, transaction rollback, HTTP timeout, retry/replay, auth, rotation, and crash-recovery tests.

## REST API

All `/v1/` routes require `X-Api-Key: local-development-key` by default. This is an **operator/control-plane API**, not tenant authentication. Set `ADMIN_KEY` before any shared deployment. Secrets appear only in customer creation and rotation responses.

```sh
curl -sS http://localhost:8080/v1/customers \
  -H 'X-Api-Key: local-development-key' -H 'Content-Type: application/json' \
  -d '{"name":"example","endpoint":"http://receivers:9090/hook/example","ratePerSecond":10}'
# Copy the returned customer id and secret. Configure demo/receivers.py with the
# secret via POST /configure, or use your own receiver that verifies signatures.

curl -i http://localhost:8080/v1/customers/CUSTOMER_ID/events \
  -H 'X-Api-Key: local-development-key' -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: invoice-123-created' -d '{"invoiceId":123}'
```

| Method | Path under `/v1/customers` | Behavior |
|---|---|---|
| POST | `/` | Create: `name`, `endpoint`, `ratePerSecond` (1–1000). Returns ID and random signing secret. |
| POST | `/{customer}/events` | Raw JSON ≤64 KiB; required idempotency key ≤200 chars. 202 new, 200 duplicate, 409 same key/different bytes, 429 backlog full. |
| GET | `/{customer}/events?state=FAILED&offset=0` | Latest delivery generation per event, 100 rows/page; state filter optional. |
| GET | `/{customer}/events/{event}` | Immutable payload, all generations, every attempt and outcome. |
| POST | `/{customer}/events/{event}/replay` | New delivery generation for a terminal failed event; same event ID. 409 if latest generation is not failed. |
| POST | `/{customer}/rotate-secret` | Body `{"graceSeconds":300}`; return new secret. A second rotation during grace returns 409. |

Idempotency is scoped to the customer and compares **exact UTF-8 request bytes**, including whitespace. Keys are retained for as long as their events. A lost acceptance response can safely be retried with the same key and bytes. Replay retains event identity so a receiver can suppress an effect that occurred before a lost acknowledgement.

## Delivery contract

This is **at-least-once attempt delivery with bounded retries**, not exactly-once processing or a guarantee that a permanently unavailable receiver eventually succeeds. A 2xx response completes the job. Network failures, 408, 429, and 5xx retry. Other statuses, including redirects, are terminal failures. There is no redirect following. Eight attempts are allowed by default; terminal failures remain inspectable and replayable.

Headers: `Webhook-Id` (stable event ID), `Webhook-Attempt` (unique attempt UUID), `Webhook-Timestamp` (Unix seconds), and `Webhook-Signature` (comma-separated `v1=<hex>` values). The HMAC-SHA256 input is:

```text
timestamp + "." + eventId + "." + exactRequestBody
```

Use the returned secret string as UTF-8 HMAC key bytes. Verify against the **raw** body with constant-time comparison, check timestamp freshness (demo uses ±300 seconds), and then atomically insert `(customer_id, event_id)` into a durable unique deduplication table together with the business effect. A duplicate that was already processed should return 2xx. Retain deduplication records at least as long as replay remains possible. Never deduplicate by attempt ID.

During rotation grace, new claims sign with both current and previous secrets. Deploy the new secret to receivers during the grace period. An already claimed request may still use the old secret after rotation; allow at least the lease duration plus network tolerance before dropping the old key. The demo receiver models verification and deduplication in memory; it is not durable receiver storage.

## Configuration

See `src/main/resources/application.yml`. Defaults: eight HTTP slots per process, one live lease per customer across processes, 2 s HTTP timeout, 10 s lease, 20 ms polling, 500 ms initial / 60 s maximum retry window, eight attempts, 10,000 active jobs per customer. Retry delay uses equal jitter in `[window/2, window]`, with exponential growth. The database reserves one dispatch every `1/ratePerSecond` seconds; idle time does not accumulate burst credits.

`DATABASE_URL`, `DATABASE_USER`, `DATABASE_PASSWORD`, `ADMIN_KEY`, `ALLOWED_HOSTS`, `WORKER_ENABLED`, `WORKER_CONCURRENCY`, `DELIVERY_TIMEOUT_MS`, `LEASE_MS`, `MAX_ATTEMPTS`, `BASE_BACKOFF_MS`, `MAX_BACKOFF_MS`, `BACKLOG_LIMIT`, and `PORT` override defaults. Compose currently sets development credentials and restricts published ports to localhost. Set `WORKER_ENABLED=false` for an API-only replica; worker-enabled replicas also expose the API.

Read [design and limitations](docs/design.md) and [measured benchmark results](docs/benchmarks.md). This is a tested portfolio baseline, not a production-hardened hosted webhook product.
