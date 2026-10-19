-- Every session has a webhook endpoint at relay, whose tables share this
-- schema, and a receiver inside settle that the visitor can break.
ALTER TABLE settle_sessions
    ADD COLUMN webhook_endpoint_id bigint,
    -- ok: verify, process once, answer 200; fail: answer 500 without
    -- processing; hang: process, then never answer.
    ADD COLUMN webhook_mode text NOT NULL DEFAULT 'ok' CHECK (webhook_mode IN ('ok', 'fail', 'hang'));

-- Every request the session's receiver got.
CREATE TABLE settle_webhook_inbox (
    id           bigserial PRIMARY KEY,
    session_id   text NOT NULL REFERENCES settle_sessions ON DELETE CASCADE,
    -- The webhook-id header: one per event, the same on every retry.
    webhook_id   text NOT NULL,
    event_type   text NOT NULL,
    -- The settle event inside the body, if it parsed.
    event_id     text,
    -- Why the signature did not verify; NULL if it did.
    verify_error text,
    -- processed: first verified receipt, acted on; duplicate: verified but
    -- acted on before; failed: answered 500 unprocessed; rejected: bad
    -- signature, answered 401.
    outcome      text NOT NULL CHECK (outcome IN ('processed', 'duplicate', 'failed', 'rejected')),
    -- The status answered; NULL when the receiver hung up without one.
    answer       int,
    received_at  timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX settle_webhook_inbox_session_idx ON settle_webhook_inbox (session_id, id DESC);
-- An event is acted on once, however often it arrives.
CREATE UNIQUE INDEX settle_webhook_inbox_processed_idx ON settle_webhook_inbox (session_id, webhook_id) WHERE outcome = 'processed';

-- Reconciliation runs: what was compared, what disagreed and what was fixed.
CREATE TABLE settle_reconciliations (
    id          bigserial PRIMARY KEY,
    trigger     text NOT NULL CHECK (trigger IN ('schedule', 'manual')),
    started_at  timestamptz NOT NULL,
    finished_at timestamptz NOT NULL,
    checked     jsonb NOT NULL,
    findings    jsonb NOT NULL,
    -- Findings left unfixed; a run is clean when there are none.
    open        int NOT NULL,
    -- Set when the run could not finish, for instance with the ledger down.
    error       text
);
