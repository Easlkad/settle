-- A platform is a merchant settle knows by configuration rather than by a
-- visitor's session: rush, a sandbox ticket shop, is one. It has a key that
-- does not expire and opens a session of its own for each sale, named by
-- its reference; it then acts on that session with its key and a
-- Settle-Session header. Such a session has no key of its own.
ALTER TABLE settle_sessions
    ALTER COLUMN key_hash DROP NOT NULL,
    ADD COLUMN platform text,
    ADD COLUMN reference text,
    -- What the session started with and how many payments it may make.
    -- Sessions open when this ran had the sandbox's defaults of the time.
    ADD COLUMN funds bigint NOT NULL DEFAULT 1000000,
    ADD COLUMN merchant_funds bigint NOT NULL DEFAULT 100000,
    ADD COLUMN max_payments int NOT NULL DEFAULT 50,
    ADD CONSTRAINT settle_sessions_owner_check
        CHECK ((platform IS NULL) = (key_hash IS NOT NULL) AND (platform IS NULL) = (reference IS NULL));
ALTER TABLE settle_sessions
    ALTER COLUMN funds DROP DEFAULT,
    ALTER COLUMN merchant_funds DROP DEFAULT,
    ALTER COLUMN max_payments DROP DEFAULT;
CREATE UNIQUE INDEX settle_sessions_reference_idx ON settle_sessions (platform, reference) WHERE platform IS NOT NULL;
