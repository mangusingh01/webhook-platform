# Reliable webhook delivery

Java 21 / Spring Boot / PostgreSQL portfolio project for Mangu Singh. Accepts JSON events durably, dispatches signed HTTP webhooks, and retains every delivery attempt. A single deployable service contains an API and a bounded worker; PostgreSQL is the durable queue.

[Run locally](#run) · [Architecture](#architecture) · [Delivery lifecycle](#delivery-lifecycle-and-replay) · [Crash recovery](#crash-recovery-and-duplicate-delivery) · [Tenant isolation](#fair-scheduling-and-tenant-isolation) · [Data model](#data-model) · [REST API](#rest-api)

## Architecture

The API and worker are modules in one Spring Boot application. PostgreSQL is both the durable event store and the outgoing queue. Customer endpoints run outside the platform.

```mermaid
flowchart TB
    producer["Producer application"]
    operator["Operator"]
    subgraph service["Spring Boot application - Java 21"]
        api["REST API: validation and idempotency"]
        worker["Worker: scheduling, signing, and delivery"]
    end
    subgraph db["PostgreSQL"]
        customers[("Customer settings and scheduling")]
        queue[("Events and delivery jobs")]
        history[("Attempt history")]
    end
    receiver["Customer webhook endpoint"]
    producer -->|"JSON and Idempotency-Key"| api
    api -->|"202 after commit"| producer
    operator -->|"Inspect, replay, rotate secrets"| api
    api -->|"Atomic event and job creation"| queue
    api --> customers
    api -->|"Read history"| history
    worker <-->|"Reserve customer rate slot"| customers
    worker <-->|"Claim lease and update state"| queue
    worker -->|"Record each attempt"| history
    worker -->|"Signed HTTP POST"| receiver
    receiver -->|"Response or timeout"| worker
```

`202 Accepted` means persistence, not delivery. Event and job creation share one database transaction: both commit or neither does. This applies the transactional outbox principle without requiring Kafka or Debezium. The producer's own business transaction is outside this boundary; a producer with a separate database still needs its own outbox to submit events reliably.

## Acceptance and delivery

Claiming and completion use separate short transactions. No database transaction remains open while the worker waits for HTTP.

```mermaid
sequenceDiagram
    autonumber
    participant P as Producer
    participant A as REST API
    participant DB as PostgreSQL
    participant W as Worker
    participant R as Customer receiver
    P->>A: POST JSON with Idempotency-Key
    A->>DB: BEGIN and lock customer
    A->>DB: Check key, payload, and backlog
    alt Same key and same payload already exist
        DB-->>A: Existing event ID
        A->>DB: COMMIT
        A-->>P: 200 with existing event ID
    else New key and admission allowed
        A->>DB: INSERT event and PENDING job
        A->>DB: COMMIT
        A-->>P: 202 with new event ID
    end
    Note over A,DB: Conflicting payload returns 409, full backlog returns 429.
    W->>W: Reserve an HTTP slot
    W->>DB: BEGIN and lock eligible customer
    W->>DB: Reserve rate slot, set lease and token, record STARTED attempt
    W->>DB: COMMIT
    W->>R: Signed POST with stable event ID
    R-->>W: HTTP response or timeout
    W->>DB: BEGIN and lock customer
    W->>DB: Verify token and unexpired lease, record outcome
    W->>DB: COMMIT
    W->>W: Release HTTP slot
```

## Delivery lifecycle and replay

The default budget is eight attempts per delivery generation. Transient failures get exponential backoff with equal jitter. Recovery marks an expired unfinished attempt `UNKNOWN`: the sender cannot determine whether the receiver processed it.

```mermaid
stateDiagram-v2
    [*] --> Pending: Event and initial job commit
    state "PENDING" as Pending
    state "IN_FLIGHT" as InFlight
    state "DELIVERED" as Delivered
    state "FAILED" as Failed
    Pending --> InFlight: Claim due job
    InFlight --> Delivered: 2xx and valid ownership
    InFlight --> Pending: Retryable failure with budget remaining
    InFlight --> Failed: Nonretryable response or exhausted budget
    InFlight --> InFlight: Expired lease reclaimed with new token
    InFlight --> Failed: Expired final attempt recovered
    Delivered --> [*]
    Failed --> [*]
    note right of Pending
        Retry network errors, 408, 429, and 5xx.
        Wait until due_at before claiming.
    end note
    note right of Failed
        Replay inserts a NEW delivery generation.
        Original state and attempt history remain.
        The event ID stays the same.
    end note
```

Replay creates a new row with a fresh attempt budget; it does not reset the failed row. Only the latest terminal failed generation can be replayed. Active or delivered events return `409`.

## Crash recovery and duplicate delivery

Requests time out after 2 seconds by default; leases expire after 10 seconds. Each claim has a UUID fencing token. Completion requires the current token and an unexpired lease, so an old worker cannot overwrite a new owner's result.

This failure scenario shows why receiver deduplication is still necessary:

```mermaid
sequenceDiagram
    autonumber
    participant A as Worker A
    participant DB as PostgreSQL
    participant R as Customer receiver
    participant B as Worker B
    A->>DB: Claim event E with token A and 10-second lease
    A->>R: POST event E
    R->>R: Atomically record E and apply business effect
    R--xA: Acknowledgement lost
    Note over A: Process pauses before recording completion
    Note over DB: Lease expires
    B->>DB: Reclaim E with token B, old attempt becomes UNKNOWN
    B->>R: Retry E with a new attempt ID
    R->>R: E already processed, skip business effect
    R-->>B: 200 OK
    B->>DB: Complete with token B and valid lease
    DB-->>B: Mark DELIVERED
    Note over A: Old process resumes
    A->>DB: Try completion with token A
    DB-->>A: Reject stale completion
```

Fencing protects sender database state; it cannot retract an HTTP request. Receivers must deduplicate by stable event ID and commit that record with their business change. The demo uses in-memory deduplication; production requires durable storage. A permanently crashed worker follows the same recovery path without the final stale-completion step.

## Fair scheduling and tenant isolation

The worker polls every 20 ms and reserves an HTTP slot before claiming. The logical customer queues below are groups of rows in one PostgreSQL table, not separate brokers.

```mermaid
flowchart TB
    capacity{"HTTP slot available?"}
    wait["Wait for a later poll"]
    subgraph backlog["PostgreSQL backlog by customer"]
        healthy["Healthy customer: ready events"]
        failing["Failing customer: events and delayed retries"]
        slow["Slow customer: ready events"]
    end
    eligible["Require due work, available rate slot, and no unexpired lease"]
    fair["Choose least recently served eligible customer\nFOR UPDATE SKIP LOCKED, recheck after locking"]
    claim["Reserve rate slot and scheduling turn\nClaim one job with lease and token"]
    send["Send HTTP outside transaction\nDefault timeout: 2 seconds"]
    finish["Record outcome and release HTTP slot"]
    capacity -->|"Yes"| eligible
    capacity -->|"No"| wait
    healthy --> eligible
    failing --> eligible
    slow --> eligible
    eligible --> fair
    fair -->|"Customer available"| claim
    fair -->|"None available, release slot"| wait
    claim --> send
    send --> finish
```

| Control | Behavior | Tradeoff |
|---|---|---|
| Process concurrency | Eight HTTP slots per worker process by default | Bounded concurrency, not a cluster-wide eight-request limit |
| Customer concurrency | One unexpired lease across workers | One slow customer cannot claim every slot; limits per-customer throughput |
| Fairness | Least recently served eligible customer gets priority | Large backlogs cannot continually jump ahead; no strict event ordering |
| Rate limiting | Persist one dispatch reservation every `1/ratePerSecond` seconds | Shared across workers; idle time does not build burst credits |
| Admission | Default 10,000 active jobs per customer | New events receive 429 when that customer's backlog is full |

Many slow customers can still occupy all slots. A paused worker can resume after lease expiry and send an overlapping request: the lease limit governs database ownership, not remote execution. Later events may overtake delayed retries. These choices favor progress and isolation over strict ordering.

## Data model

An event is the immutable notification; a delivery is one generation of work; an attempt is one claim within that generation. Separate records preserve history across retries and replay.

```mermaid
erDiagram
    CUSTOMERS ||--o{ EVENTS : owns
    CUSTOMERS ||--o{ DELIVERIES : schedules
    EVENTS ||--|{ DELIVERIES : has
    DELIVERIES ||--o{ ATTEMPTS : records
    CUSTOMERS {
        uuid id PK
        text endpoint
        text secret
        text previous_secret
        timestamptz previous_until
        integer rate_per_second
        timestamptz next_allowed_at
        bigint turn
    }
    EVENTS {
        uuid id PK
        uuid customer_id FK
        varchar idempotency_key
        text payload
        timestamptz created_at
    }
    DELIVERIES {
        uuid id PK
        uuid event_id FK
        uuid customer_id FK
        integer generation
        text state
        integer attempts
        timestamptz due_at
        timestamptz lease_until
        uuid token
        timestamptz completed_at
    }
    ATTEMPTS {
        uuid id PK
        uuid delivery_id FK
        integer attempt_no
        timestamptz started_at
        timestamptz finished_at
        text outcome
        integer http_status
        text error
    }
```

Unique constraints enforce `(customer_id, idempotency_key)`, `(event_id, generation)`, and `(delivery_id, attempt_no)`. The attempt ID is also the fencing token. A `STARTED` record proves a claim occurred, not that the receiver saw a request.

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
