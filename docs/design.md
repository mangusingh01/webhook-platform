# Design decisions and failure semantics

## Transactional queue

The event record and its first delivery job commit in one PostgreSQL transaction. Returning 202 means both are durable subject to PostgreSQL's configured durability. No HTTP operation occurs inside that transaction. This applies the [transactional outbox principle](https://microservices.io/patterns/data/transactional-outbox.html): persist the intention atomically and relay it separately. Here the destination is directly an HTTP receiver, so the deliveries table is also the outbox. Kafka and Debezium would add components without removing the HTTP acknowledgement ambiguity.

This API does not atomically commit changes in a caller's unrelated database. Such callers still need their own transactional outbox or another reliable integration with this acceptance API. See also [AWS's transactional outbox guidance](https://docs.aws.amazon.com/prescriptive-guidance/latest/cloud-design-patterns/transactional-outbox.html).

## Queue state and locking

`PENDING → IN_FLIGHT → DELIVERED`; transient failures go back to `PENDING` at a future due time. Exhaustion and nonretryable responses become `FAILED`. Replay adds a new generation; it never deletes or edits past attempts.

Acceptance, replay, claims, and completion lock the customer row first. Claims choose the least recently served eligible customer with `FOR UPDATE SKIP LOCKED`, reserve its next rate slot, claim a due job, and record a STARTED attempt in a short transaction. Scheduling turns come from a PostgreSQL sequence; sequence gaps are harmless. A fresh snapshot rechecks eligibility after acquiring the lock. Network I/O starts only after commit.

There is at most one **unexpired database lease** per customer, even with multiple worker processes. A customer's queue length cannot fill the HTTP pool: each customer occupies one slot. Eligible customers rotate in scheduling-turn order. A slow customer times out after two seconds; later due events can overtake a retrying event. There is no strict ordering guarantee. When the number of slow customers exceeds available slots, healthy customers can still wait for slots; fairness is not reserved capacity or a latency SLO.

Every claim has a UUID fencing token. Completion requires the same token and an unexpired lease. On lease expiry, the next claim changes the unfinished attempt to UNKNOWN and records a new attempt. Expired final attempts become FAILED rather than being retried forever. Unknown attempts count toward the attempt budget, even if the process died before sending.

| Failure point | Outcome |
|---|---|
| Before acceptance commits | Neither event nor job exists; client retries same idempotency key. |
| Commit succeeds, API response lost | Retry returns the existing event; no second job. |
| After claim, before send | Lease expires; next worker retries. Attempt remains auditable as UNKNOWN. |
| Receiver processes, response lost | Sender may retry; receiver deduplication prevents a second effect. |
| Receiver acknowledges, worker dies before completion | Lease expires; same ambiguity and deduplication requirement. |
| Old process resumes after reassignment | Fencing rejects its DB completion. Its HTTP request cannot be recalled. |
| PostgreSQL unavailable during completion | Attempt eventually expires and is retried after database recovery. |

Database time controls leases, due times, and rate reservations. Application clocks sign requests, so hosts need clock synchronization. Transactions do not span HTTP. Fixed request deadlines are shorter than leases; long process pauses can still cause physical overlapping requests after reassignment. This is inherent without receiver cooperation. Per-customer rate limiting applies to claim reservations; a paused process may send its already reserved request late.

## Isolation and admission

Active backlog per customer is bounded. Each customer serializes acceptance and delivery transitions briefly through its row lock, favoring correctness over extreme single-customer throughput. The worker acquires a semaphore before claiming, so it never claims an unbounded in-memory batch. The JDBC connection pool and HTTP concurrency are bounded. Request bodies are limited to 64 KiB, including chunked input. HTTP response bodies are closed after receiving headers, and redirects are disabled.

Scheduling currently scans eligible customers using indexed queue lookups. This is appropriate for the demonstrated small tenant count, not a proven scheduler for millions of tenants. Retained history can grow without limit. Add measured index tuning, retention/partitioning, weighted scheduling, or a broker only after a workload justifies them.

## Security and operational boundaries

The operator API has one shared key and can access all customers. Tenant-scoped authorization, per-operator audit logs, ingress request quotas, and provisioning quotas are not implemented. HMAC secrets are stored in plaintext in this demo database; production needs envelope encryption / KMS and restricted database access. Secrets and bodies are not logged by the worker.

Endpoints require operator-allowlisted hostnames. This is not a complete SSRF defense against a malicious or rebinding allowlisted DNS name: production must enforce outbound destination policy through a controlled proxy/firewall, restrict ports/IP ranges, and require HTTPS. HTTP is intentionally permitted for local receivers. Configure external ingress limits and slow-client timeouts. Demo receiver administration is unauthenticated and must remain local.

Retry-After, circuit breakers, per-endpoint concurrency greater than one, payload schemas, deletion APIs, retention, metrics export, tracing, and a UI are not included. The health endpoint checks PostgreSQL; inspect queue state with the API/SQL. PostgreSQL backups, replication, disaster recovery, secrets management, TLS termination, and deployment SLOs are operational work still needed.

## Operational queries

Run through `docker compose exec db psql -U webhooks`:

```sql
-- Active backlog and age by customer.
SELECT d.customer_id, d.state, count(*),
       max(clock_timestamp() - e.created_at) AS oldest_age
FROM deliveries d JOIN events e ON e.id=d.event_id
WHERE d.state IN ('PENDING','IN_FLIGHT') GROUP BY d.customer_id,d.state;

-- Ambiguous attempts caused by interrupted workers or expired leases.
SELECT * FROM attempts WHERE outcome='UNKNOWN' ORDER BY started_at DESC LIMIT 100;

-- Receiver acknowledgements recorded by the sender.
SELECT outcome,http_status,count(*) FROM attempts GROUP BY outcome,http_status;
```
