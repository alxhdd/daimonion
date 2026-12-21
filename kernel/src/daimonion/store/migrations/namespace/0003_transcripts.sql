-- Namespace database, migration 0003: transcripts.
--
-- Everything said and done in a session of an outside agent. What the machine
-- sends arrives raw and waits in an inbox (raw_entries). The reader for that
-- outside agent turns it into the unified transcript: turns, the pieces of
-- each turn, tool calls and their results, and tool output stored apart.
--
-- Two group roles are granted here. daimonion_kernel is the agent logins: it
-- may add and read, and no more, except where a line below says so.
-- daimonion_owner is the owner logins: it may read, and nothing else.

-- A session whose content has arrived: where it came from, and whether it is a
-- child session. The ids point into the shared database, which this one cannot
-- reach, so Postgres cannot check them.
CREATE TABLE captured_sessions (
    session    uuid        PRIMARY KEY,
    created_at timestamptz NOT NULL DEFAULT now(),
    project    uuid,
    host       text        NOT NULL,
    machine    text        NOT NULL,
    -- For a child session, the session it was started from.
    parent     uuid
);

CREATE INDEX captured_sessions_by_parent ON captured_sessions (parent) WHERE parent IS NOT NULL;

GRANT SELECT, INSERT ON captured_sessions TO daimonion_kernel;

-- The inbox: one row per raw entry, exactly as it was on the machine. For
-- Claude Code that is one line of a session file, or one whole file that sits
-- beside it.
CREATE TABLE raw_entries (
    id          uuid        PRIMARY KEY DEFAULT uuidv7(),
    received_at timestamptz NOT NULL DEFAULT now(),
    session     uuid        NOT NULL REFERENCES captured_sessions (session),
    -- 'transcript' for the session file itself, otherwise the file's path
    -- below the session's own folder.
    file        text        NOT NULL CHECK (file <> ''),
    -- Its place in that file, counted in lines from 0; 0 for a file sent whole.
    position    bigint      NOT NULL CHECK (position >= 0),
    -- The SHA-256 of the raw text, in hexadecimal: the entry's own id.
    key         text        NOT NULL CHECK (key <> ''),
    -- Its size on the machine, in bytes.
    size        bigint      NOT NULL CHECK (size >= 0),
    -- Empty when the entry was too large to send, when it holds a character
    -- the database cannot hold, or once the backup time has passed.
    raw         text,
    state       text        NOT NULL DEFAULT 'waiting'
                CHECK (state IN ('waiting', 'read', 'not_understood')),
    -- Why it was not understood, in one plain line.
    reason      text,
    read_at     timestamptz,
    emptied_at  timestamptz,
    -- Delivered twice, stored once. The key stays when the raw text is emptied,
    -- so an entry sent again after that is still ignored.
    UNIQUE (session, file, key)
);

-- What a reading asks for: the entries of a session that are not read yet.
CREATE INDEX raw_entries_unread ON raw_entries (session) WHERE state <> 'read';
-- What the daily sweep asks for.
CREATE INDEX raw_entries_to_empty ON raw_entries (read_at) WHERE raw IS NOT NULL AND state = 'read';

-- Only the mark and the raw text can change, never what was received.
GRANT SELECT, INSERT, UPDATE (state, reason, read_at, raw, emptied_at)
    ON raw_entries TO daimonion_kernel;

-- A turn is an observation: the owner's message, stored when it arrives.
-- Everything the outside agent did in answer is a row in pieces. Nothing here
-- is updated, so whether a turn is finished is worked out, not stored.
ALTER TABLE observations
    DROP CONSTRAINT observations_kind_check,
    ADD CONSTRAINT observations_kind_check CHECK (kind IN ('note', 'turn')),
    -- A turn may open with a picture and no words.
    DROP CONSTRAINT observations_body_check,
    ADD CONSTRAINT observations_body_check CHECK (kind = 'turn' OR body <> ''),
    -- False in a child session, where the message is the parent model's.
    ADD COLUMN from_owner boolean,
    -- The outside agent's own time for the message.
    ADD COLUMN said_at    timestamptz,
    -- Its place in the session: the position of the raw entry it was read from.
    ADD COLUMN place      bigint,
    -- The raw entry it was read from, and which of that entry's findings it is.
    ADD COLUMN entry      uuid REFERENCES raw_entries (id),
    ADD COLUMN part       integer,
    ADD CONSTRAINT observations_turn_check CHECK (
        kind <> 'turn'
        OR (from_owner IS NOT NULL AND place IS NOT NULL AND entry IS NOT NULL
            AND part IS NOT NULL AND session IS NOT NULL)
    );

-- What was found in an entry is stored once, however often it is read.
CREATE UNIQUE INDEX turns_once ON observations (entry, part) WHERE kind = 'turn';
CREATE INDEX turns_by_session ON observations (session, place, part) WHERE kind = 'turn';

-- One thing the outside agent did or said in a session. A piece belongs to the
-- newest turn at or before its place; one before the first turn belongs to none.
CREATE TABLE pieces (
    id         uuid        PRIMARY KEY DEFAULT uuidv7(),
    created_at timestamptz NOT NULL DEFAULT now(),
    session    uuid        NOT NULL,
    place      bigint      NOT NULL,
    entry      uuid        NOT NULL REFERENCES raw_entries (id),
    part       integer     NOT NULL,
    kind       text        NOT NULL CHECK (kind IN ('reply', 'call', 'agent_summary', 'notice')),
    said_at    timestamptz,
    -- Exactly the text in the entry. Empty for a call, whose record is in calls.
    body       text,
    UNIQUE (entry, part)
);

CREATE INDEX pieces_by_session ON pieces (session, place, part);

GRANT SELECT, INSERT ON pieces TO daimonion_kernel;

-- A tool call: the tool and its input. Never its output.
CREATE TABLE calls (
    id        uuid PRIMARY KEY,
    piece     uuid NOT NULL REFERENCES pieces (id),
    session   uuid NOT NULL,
    -- The outside agent's own id for the call.
    host_call text NOT NULL CHECK (host_call <> ''),
    tool      text NOT NULL,
    -- As the outside agent recorded it, usually JSON.
    input     text NOT NULL,
    UNIQUE (session, host_call)
);

GRANT SELECT, INSERT ON calls TO daimonion_kernel;

-- What came back from a call: whether it failed and how large its output is.
-- This row stays whatever happens to the output.
CREATE TABLE results (
    call       uuid        PRIMARY KEY REFERENCES calls (id),
    created_at timestamptz NOT NULL DEFAULT now(),
    entry      uuid        NOT NULL REFERENCES raw_entries (id),
    failed     boolean     NOT NULL,
    -- The output's size in bytes, when the result says it.
    size       bigint      CHECK (size >= 0),
    -- When the output did not come with the result: the file of the session's
    -- store it was put in, which arrives as a raw entry of its own.
    awaits     text
);

CREATE INDEX results_awaiting ON results (awaits) WHERE awaits IS NOT NULL;

GRANT SELECT, INSERT ON results TO daimonion_kernel;

-- That an output arrived, and whether it was stored: under "keep none" it is
-- not. This row stays when the output itself is removed, which is how a
-- transcript can say "discarded".
CREATE TABLE output_arrivals (
    call       uuid        PRIMARY KEY REFERENCES calls (id),
    created_at timestamptz NOT NULL DEFAULT now(),
    size       bigint      NOT NULL CHECK (size >= 0),
    stored     boolean     NOT NULL
);

GRANT SELECT, INSERT ON output_arrivals TO daimonion_kernel;

-- Tool output, apart from the turns. The only table here whose rows are ever
-- removed.
CREATE TABLE outputs (
    call      uuid        PRIMARY KEY REFERENCES calls (id),
    stored_at timestamptz NOT NULL DEFAULT now(),
    size      bigint      NOT NULL CHECK (size >= 0),
    body      text        NOT NULL,
    -- Kept whatever its size. Nothing sets this yet.
    matters   boolean     NOT NULL DEFAULT false
);

CREATE INDEX outputs_by_age ON outputs (stored_at);

GRANT SELECT, INSERT, DELETE ON outputs TO daimonion_kernel;

-- Which call of a session started which child session. The child is named as
-- the outside agent's store names it, below the parent's own folder.
CREATE TABLE child_links (
    session    uuid        NOT NULL,
    child      text        NOT NULL CHECK (child <> ''),
    created_at timestamptz NOT NULL DEFAULT now(),
    call       uuid        NOT NULL REFERENCES calls (id),
    PRIMARY KEY (session, child)
);

GRANT SELECT, INSERT ON child_links TO daimonion_kernel;

-- The owner's setting for tool output. A change adds a row and the newest row
-- is in force, so every earlier version is kept. With no row a namespace keeps
-- everything. Only the admin role adds one, from the command line.
CREATE TABLE output_settings (
    id          uuid        PRIMARY KEY DEFAULT uuidv7(),
    created_at  timestamptz NOT NULL DEFAULT now(),
    keep        text        NOT NULL CHECK (keep IN ('all', 'what_matters', 'none')),
    -- Bytes. Output up to this size is always kept under 'what_matters'.
    limit_bytes bigint      NOT NULL CHECK (limit_bytes >= 0)
);

GRANT SELECT ON output_settings TO daimonion_kernel;

-- The owner logins read every table of the namespace and change none. A later
-- migration that adds a table grants it here in the same way.
GRANT SELECT ON ALL TABLES IN SCHEMA public TO daimonion_owner;
