CREATE TABLE accounts (
    id UUID PRIMARY KEY,
    name TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE webhook_endpoints (
    id UUID PRIMARY KEY,
    account_id UUID NOT NULL REFERENCES accounts (id),
    url TEXT NOT NULL,
    secret TEXT NOT NULL,
    enabled BOOLEAN NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_webhook_endpoints_account_enabled
    ON webhook_endpoints (account_id)
    WHERE enabled;

CREATE TABLE messages (
    id UUID PRIMARY KEY,
    account_id UUID NOT NULL REFERENCES accounts (id),
    idempotency_key TEXT NOT NULL,
    request_hash VARCHAR(64) NOT NULL,
    recipient TEXT NOT NULL,
    body TEXT NOT NULL,
    status VARCHAR(32) NOT NULL,
    carrier_due_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    CONSTRAINT uq_messages_account_idempotency UNIQUE (account_id, idempotency_key)
);

CREATE INDEX idx_messages_carrier_due
    ON messages (carrier_due_at)
    WHERE status = 'ACCEPTED';

CREATE TABLE outbox_events (
    id UUID PRIMARY KEY,
    account_id UUID NOT NULL REFERENCES accounts (id),
    message_id UUID NOT NULL REFERENCES messages (id),
    endpoint_id UUID NOT NULL REFERENCES webhook_endpoints (id),
    event_type VARCHAR(64) NOT NULL,
    payload TEXT NOT NULL,
    status VARCHAR(16) NOT NULL,
    attempts INTEGER NOT NULL,
    next_attempt_at TIMESTAMPTZ NOT NULL,
    claimed_by TEXT,
    claimed_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    delivered_at TIMESTAMPTZ,
    last_error TEXT
);

CREATE INDEX idx_outbox_events_claim
    ON outbox_events (status, next_attempt_at, created_at);

CREATE INDEX idx_outbox_events_stale_claim
    ON outbox_events (status, claimed_at)
    WHERE status = 'PROCESSING';

CREATE TABLE dead_letter_events (
    id UUID PRIMARY KEY,
    account_id UUID NOT NULL REFERENCES accounts (id),
    message_id UUID NOT NULL REFERENCES messages (id),
    endpoint_id UUID NOT NULL REFERENCES webhook_endpoints (id),
    event_type VARCHAR(64) NOT NULL,
    payload TEXT NOT NULL,
    attempts INTEGER NOT NULL,
    last_error TEXT,
    dead_at TIMESTAMPTZ NOT NULL,
    replayed_at TIMESTAMPTZ
);

CREATE INDEX idx_dead_letter_events_endpoint
    ON dead_letter_events (endpoint_id, dead_at);
