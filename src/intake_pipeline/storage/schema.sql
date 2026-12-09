-- Durable queue and results. Item ownership is fenced by a fresh token per claim.
CREATE TABLE tenants (
    tenant text PRIMARY KEY,
    last_claimed timestamptz NOT NULL DEFAULT 'epoch'
);
CREATE TABLE runs (
    run_id uuid PRIMARY KEY,
    tenant text NOT NULL REFERENCES tenants,
    corpus_id text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (tenant, run_id)
);
CREATE TABLE items (
    item_id uuid PRIMARY KEY,
    tenant text NOT NULL,
    run_id uuid NOT NULL,
    corpus_id text NOT NULL,
    source_path text NOT NULL,
    extension text NOT NULL,
    sha256 text NOT NULL,
    bytes bigint NOT NULL,
    content bytea NOT NULL,
    ordinal integer NOT NULL,
    state text NOT NULL DEFAULT 'pending'
        CHECK (state IN ('pending','processing','succeeded','empty_content','decode_failed','failed')),
    extracted_text text,
    annotation jsonb,
    error jsonb,
    attempts integer NOT NULL DEFAULT 0,
    claims integer NOT NULL DEFAULT 0,
    next_attempt_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    owner_token uuid,
    worker_id text,
    lease_until timestamptz,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (tenant, run_id) REFERENCES runs (tenant, run_id),
    UNIQUE (tenant, item_id),
    UNIQUE (tenant, run_id, source_path)
);
CREATE INDEX items_queue ON items (tenant, next_attempt_at, ordinal)
    WHERE state IN ('pending','processing');
CREATE INDEX items_run_state ON items (tenant, run_id, state);
CREATE TABLE annotation_slots (
    slot_id integer PRIMARY KEY CHECK (slot_id IN (1, 2)),
    owner_token uuid,
    lease_until timestamptz NOT NULL DEFAULT 'epoch'
);
INSERT INTO annotation_slots (slot_id) VALUES (1), (2);

-- Small audit tables: enough to prove recovery and reconcile uncertain HTTP outcomes.
CREATE TABLE work_claims (
    owner_token uuid PRIMARY KEY,
    tenant text NOT NULL,
    item_id uuid NOT NULL,
    worker_id text NOT NULL,
    claimed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    processing_started_at timestamptz,
    finished_at timestamptz,
    FOREIGN KEY (tenant, item_id) REFERENCES items (tenant, item_id) ON DELETE CASCADE
);
CREATE TABLE annotation_attempts (
    tenant text NOT NULL,
    item_id uuid NOT NULL,
    attempt integer NOT NULL,
    owner_token uuid NOT NULL REFERENCES work_claims,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at timestamptz,
    http_status integer,
    error jsonb,
    retry_delay double precision,
    retry_at timestamptz,
    PRIMARY KEY (tenant, item_id, attempt),
    FOREIGN KEY (tenant, item_id) REFERENCES items (tenant, item_id) ON DELETE CASCADE
);
CREATE INDEX items_expired ON items (tenant, lease_until) WHERE state='processing';
