-- Namespace database, migration 0001: explicit notes and the memories made from them.
--
-- One namespace is one database. This file is run in each of them by the admin
-- role, which owns every table. The kernel never connects as that role: it uses
-- the namespace's own login, a member of the group role daimonion_kernel, and
-- can do only what is granted below. A login may connect to its own database
-- and no other, which is what keeps the namespaces apart.

-- What a host sent, unvetted. Rows are added and never changed: the kernel's
-- role is granted INSERT and SELECT, so an UPDATE is refused by Postgres itself.
CREATE TABLE observations (
    -- UUIDv7: ordered by time, and safe to make on any machine before the row
    -- is sent, so a delivery that is retried cannot be stored twice.
    id         uuid        PRIMARY KEY DEFAULT uuidv7(),
    created_at timestamptz NOT NULL DEFAULT now(),
    kind       text        NOT NULL CHECK (kind IN ('note')),
    host       text        NOT NULL,
    machine    text        NOT NULL,
    body       text        NOT NULL CHECK (body <> '')
);

GRANT SELECT, INSERT ON observations TO daimonion_kernel;

-- What the instance holds to be true. A memory's text is never rewritten: a
-- replacement is a new row. Only its status may change, and the grant says so.
CREATE TABLE memories (
    id         uuid        PRIMARY KEY DEFAULT uuidv7(),
    created_at timestamptz NOT NULL DEFAULT now(),
    kind       text        NOT NULL
               CHECK (kind IN ('decision', 'proposal', 'fact', 'preference', 'summary')),
    status     text        NOT NULL DEFAULT 'current'
               CHECK (status IN ('current', 'superseded', 'retired')),
    body       text        NOT NULL CHECK (body <> ''),
    -- Kept in step with body by Postgres, so a search can never see stale words.
    search     tsvector    GENERATED ALWAYS AS (to_tsvector('english', body)) STORED
);

GRANT SELECT, INSERT, UPDATE (status) ON memories TO daimonion_kernel;

-- Only memories in use are searched, so only they are indexed.
CREATE INDEX memories_search ON memories USING gin (search) WHERE status = 'current';

-- Which observations a memory came from. A memory can rest on several
-- observations, and one observation can support several memories.
CREATE TABLE memory_sources (
    memory_id      uuid NOT NULL REFERENCES memories (id),
    observation_id uuid NOT NULL REFERENCES observations (id),
    PRIMARY KEY (memory_id, observation_id)
);

GRANT SELECT, INSERT ON memory_sources TO daimonion_kernel;

-- The primary key answers "what did this memory come from"; this answers the
-- reverse, "what was made from this observation".
CREATE INDEX memory_sources_by_observation ON memory_sources (observation_id);
