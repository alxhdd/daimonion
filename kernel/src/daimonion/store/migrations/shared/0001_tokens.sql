-- Shared database, migration 0001: machine tokens.
--
-- The shared database holds no memory, only who may connect. The kernel reads it
-- with a login of its own, daimonion_tokens, which can change nothing here:
-- tokens are made and revoked by the admin role, from the command line.

CREATE TABLE tokens (
    id         uuid        PRIMARY KEY DEFAULT uuidv7(),
    created_at timestamptz NOT NULL DEFAULT now(),
    machine    text        NOT NULL CHECK (machine <> ''),
    -- SHA-256 of the token. The token itself is shown once and never stored.
    token_hash bytea       NOT NULL UNIQUE,
    namespaces text[]      NOT NULL CHECK (cardinality(namespaces) > 0),
    revoked_at timestamptz
);

-- One token in use per machine, so revoking a machine leaves nothing behind.
CREATE UNIQUE INDEX tokens_one_in_use ON tokens (machine) WHERE revoked_at IS NULL;

GRANT SELECT ON tokens TO daimonion_tokens;
