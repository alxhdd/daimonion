-- Namespace database, migration 0004: the queue.
--
-- Anything slow the kernel does is a row here. A face adds the row in the same
-- transaction as what caused it, and a worker process runs it later. Rows are
-- never removed: done and failed items stay as the record of what was run.

CREATE TABLE queue_items (
    -- Made by the kernel before the row is sent, so adding is safe to repeat.
    id          uuid        PRIMARY KEY,
    created_at  timestamptz NOT NULL,
    -- What sort of work it is. The code holds one handler per kind.
    kind        text        NOT NULL CHECK (kind <> ''),
    -- Ids and small values. The text they point at stays in its own table.
    payload     jsonb       NOT NULL DEFAULT '{}',
    -- Optional. Among pending items a kind and key exist once.
    key         text        CHECK (key <> ''),
    -- The earliest it may start.
    run_at      timestamptz NOT NULL,
    state       text        NOT NULL DEFAULT 'pending'
                CHECK (state IN ('pending', 'running', 'done', 'failed', 'replaced')),
    -- How often it has been claimed.
    attempts    integer     NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    -- The item whose handler added this one.
    parent      uuid        REFERENCES queue_items (id),
    -- The worker running it, and until when its claim holds without renewal.
    claimed_by  text,
    claimed_at  timestamptz,
    claim_until timestamptz,
    finished_at timestamptz,
    -- What the last failed try said, in one line.
    error       text,
    CHECK ((state = 'running') = (claimed_by IS NOT NULL AND claim_until IS NOT NULL))
);

-- Adding with a key that is already waiting moves the waiting item instead.
-- A partial unique index: it only counts the rows its WHERE lets in.
CREATE UNIQUE INDEX queue_one_pending_per_key ON queue_items (kind, key)
    WHERE state = 'pending' AND key IS NOT NULL;
-- What a claim asks for: the pending items, the soonest first.
CREATE INDEX queue_pending ON queue_items (run_at, id) WHERE state = 'pending';
-- What a claim checks: what is running, by kind.
CREATE INDEX queue_running ON queue_items (kind, key) WHERE state = 'running';
CREATE INDEX queue_failed ON queue_items (finished_at) WHERE state = 'failed';
CREATE INDEX queue_children ON queue_items (parent) WHERE parent IS NOT NULL;

-- The agent logins add items and move them through their states. What an item
-- is (its kind, its parent, when it was made) cannot be changed, and no row
-- can be removed.
GRANT SELECT, INSERT,
      UPDATE (payload, run_at, state, attempts, claimed_by, claimed_at, claim_until,
              finished_at, error)
    ON queue_items TO daimonion_kernel;

-- The owner logins read it, as they read every table.
GRANT SELECT ON queue_items TO daimonion_owner;
