-- Namespace database, migration 0002: project scope, and the prepared handover.

-- Where a note was said. Both ids point into the shared database, which this
-- one cannot reach, so Postgres cannot check them: the kernel fills them in
-- from the list it keeps there. Empty outside any repository, or when the
-- kernel could not tell where a call came from.
ALTER TABLE observations
    ADD COLUMN project uuid,
    ADD COLUMN session uuid;

-- A memory's scope: one project, or empty for general. Like the body it is
-- fixed once the row is added: the kernel's role may still update status only.
ALTER TABLE memories
    ADD COLUMN project uuid;

-- A handover reads the general memories and one project's, kind by kind.
CREATE INDEX memories_by_scope ON memories (project, kind) WHERE status = 'current';

-- The memories part of a handover, prepared ahead so that a session start only
-- reads. One row per project, and one with no project for sessions outside any
-- repository.
--
-- Unlike everything else here this is not a record of anything. It is worked
-- out from the memories and can be built again at any time, so the kernel's
-- role may rewrite it.
CREATE TABLE handovers (
    project  uuid,
    built_at timestamptz NOT NULL DEFAULT now(),
    -- Set in the same transaction as the change to memory that made it so, and
    -- cleared when the row is built again.
    stale    boolean     NOT NULL DEFAULT false,
    body     text        NOT NULL,
    -- The memories the body holds, in the order it holds them.
    memories uuid[]      NOT NULL,
    left_out integer     NOT NULL CHECK (left_out >= 0),
    -- Two empty values count as equal here, so there is one row without a project.
    UNIQUE NULLS NOT DISTINCT (project)
);

GRANT SELECT, INSERT, UPDATE ON handovers TO daimonion_kernel;

-- Which memories a session has been given. A session that is resumed is given
-- only what is not listed here yet.
CREATE TABLE handover_deliveries (
    session   uuid        NOT NULL,
    memory_id uuid        NOT NULL REFERENCES memories (id),
    given_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (session, memory_id)
);

GRANT SELECT, INSERT ON handover_deliveries TO daimonion_kernel;
