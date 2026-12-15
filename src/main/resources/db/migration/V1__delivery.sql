CREATE SEQUENCE scheduling_turn;
CREATE TABLE customers (
 id uuid PRIMARY KEY,
 name text NOT NULL,
 endpoint text NOT NULL,
 secret text NOT NULL,
 previous_secret text,
 previous_until timestamptz,
 rate_per_second integer NOT NULL CHECK (rate_per_second BETWEEN 1 AND 1000),
 next_allowed_at timestamptz NOT NULL DEFAULT '-infinity',
 turn bigint NOT NULL DEFAULT 0
);
CREATE TABLE events (
 id uuid PRIMARY KEY,
 customer_id uuid NOT NULL REFERENCES customers(id),
 idempotency_key varchar(200) NOT NULL,
 payload text NOT NULL,
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 UNIQUE(customer_id, idempotency_key)
);
CREATE TABLE deliveries (
 id uuid PRIMARY KEY,
 event_id uuid NOT NULL REFERENCES events(id),
 customer_id uuid NOT NULL REFERENCES customers(id),
 generation integer NOT NULL DEFAULT 0,
 state text NOT NULL CHECK (state IN ('PENDING','IN_FLIGHT','DELIVERED','FAILED')),
 attempts integer NOT NULL DEFAULT 0,
 due_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 lease_until timestamptz,
 token uuid,
 completed_at timestamptz,
 UNIQUE(event_id, generation)
);
CREATE INDEX ready_deliveries ON deliveries(customer_id,due_at) WHERE state IN ('PENDING','IN_FLIGHT');
CREATE INDEX event_listing ON events(customer_id,created_at DESC);
CREATE TABLE attempts (
 id uuid PRIMARY KEY,
 delivery_id uuid NOT NULL REFERENCES deliveries(id),
 attempt_no integer NOT NULL,
 started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 finished_at timestamptz,
 outcome text NOT NULL DEFAULT 'STARTED',
 http_status integer,
 error text,
 UNIQUE(delivery_id,attempt_no)
);
