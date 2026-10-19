-- The conveyor workflows that carry a payment and its refund, and why the
-- last refund failed (the payment stays succeeded then).
ALTER TABLE settle_payments
    ADD COLUMN workflow_id         bigint,
    ADD COLUMN refund_workflow_id  bigint,
    ADD COLUMN refund_failure_code text,
    -- Refunds asked for so far: each one's ledger transfers and bank
    -- operation are named by its number, so a failed refund can be retried.
    ADD COLUMN refunds             int NOT NULL DEFAULT 0;

-- The sandbox bank's own books. The bank stands outside settle's payment
-- code, which reaches it only over HTTP; reconciliation compares these rows
-- with the payments and the ledger.
CREATE TABLE settle_bank_operations (
    -- The caller's reference, which makes a repeated request idempotent.
    id           text PRIMARY KEY,
    kind         text NOT NULL CHECK (kind IN ('charge', 'refund')),
    -- The session the operation was made for.
    merchant     text NOT NULL,
    -- The charge a refund gives back.
    charge_id    text REFERENCES settle_bank_operations ON DELETE CASCADE,
    amount       bigint NOT NULL CHECK (amount > 0),
    scenario     text NOT NULL,
    status       text NOT NULL CHECK (status IN ('approved', 'declined')),
    decline_code text,
    created_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX settle_bank_operations_merchant_idx ON settle_bank_operations (merchant);
CREATE UNIQUE INDEX settle_bank_operations_refund_idx ON settle_bank_operations (charge_id) WHERE kind = 'refund' AND status = 'approved';
