CREATE TABLE settle_sessions (
    -- ses_<20>; also the prefix of the session's ledger accounts and transfers.
    id         text PRIMARY KEY,
    -- SHA-256 of the API key. The key itself is shown once and never stored.
    key_hash   bytea NOT NULL UNIQUE,
    -- opening: its ledger accounts are being made; closing: they are being
    -- swept and purged, after which the row is deleted.
    state      text NOT NULL DEFAULT 'opening' CHECK (state IN ('opening', 'active', 'closing')),
    -- Payments created so far, against the per-session limit.
    payments   int NOT NULL DEFAULT 0,
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL
);
CREATE INDEX settle_sessions_expires_idx ON settle_sessions (expires_at);

-- No balances here: they live only in the ledger.
CREATE TABLE settle_payments (
    id                  text PRIMARY KEY,
    session_id          text NOT NULL REFERENCES settle_sessions ON DELETE CASCADE,
    amount              bigint NOT NULL CHECK (amount > 0),
    scenario            text NOT NULL,
    description         text,
    status              text NOT NULL CHECK (status IN ('requires_confirmation', 'processing', 'succeeded', 'failed', 'refunded')),
    failure_code        text,
    -- Set once a refund is asked for; the status turns refunded when it is done.
    refund_requested_at timestamptz,
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX settle_payments_session_idx ON settle_payments (session_id, created_at DESC, id DESC);
CREATE INDEX settle_payments_in_flight_idx ON settle_payments (session_id)
    WHERE status = 'processing' OR (status = 'succeeded' AND refund_requested_at IS NOT NULL);

-- Every step a payment went through, status changes and the steps between.
CREATE TABLE settle_timeline (
    id         bigserial PRIMARY KEY,
    payment_id text NOT NULL REFERENCES settle_payments ON DELETE CASCADE,
    -- The payment's status after the step.
    status     text NOT NULL,
    step       text NOT NULL,
    detail     text NOT NULL DEFAULT '',
    at         timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX settle_timeline_payment_idx ON settle_timeline (payment_id, id);

-- Events a visitor can list and, later, receive as webhooks.
CREATE TABLE settle_events (
    id         bigserial PRIMARY KEY,
    public_id  text NOT NULL UNIQUE,
    session_id text NOT NULL REFERENCES settle_sessions ON DELETE CASCADE,
    type       text NOT NULL,
    payment_id text NOT NULL,
    -- The payment as it was when the event happened.
    data       jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX settle_events_session_idx ON settle_events (session_id, id);

-- A row is written in the same transaction as the request's effects, so it
-- exists exactly when they do. A second request with the key waits on the
-- first one's uncommitted row.
CREATE TABLE settle_idempotency (
    session_id   text NOT NULL REFERENCES settle_sessions ON DELETE CASCADE,
    key          text NOT NULL,
    -- SHA-256 of method, path and body.
    request_hash bytea NOT NULL,
    status_code  int NOT NULL,
    response     bytea NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (session_id, key)
);
