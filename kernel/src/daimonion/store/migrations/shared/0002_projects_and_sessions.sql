-- Shared database, migration 0002: the list of projects and sessions.
--
-- They live here and not in a namespace's database because the kernel has to
-- know which namespace a session belongs to before it can open that namespace.
-- No memory is stored here: only which repository is which, and where a session
-- was started.
--
-- The kernel reaches these tables with a login of its own, daimonion_registry.
-- It may read and add rows and nothing else, so everything here is add-only:
-- when a fact changes, a newer row says so, and the old row stays as history.
-- That login cannot read the tokens, and the tokens login cannot read this.

CREATE TABLE projects (
    id         uuid        PRIMARY KEY DEFAULT uuidv7(),
    created_at timestamptz NOT NULL DEFAULT now(),
    -- A project is in exactly one namespace. The same repository used on both
    -- sides is two projects, one row each.
    namespace  text        NOT NULL CHECK (namespace <> ''),
    -- Lets the tables below point at a project together with its namespace, so
    -- that Postgres itself refuses a remote or a session filed under the wrong one.
    UNIQUE (id, namespace)
);

-- The git remote addresses a project is known by, tidied so that every spelling
-- of one address is the same text. A repository without a remote has no row
-- here and is known by its roots alone.
CREATE TABLE project_remotes (
    namespace  text        NOT NULL,
    remote     text        NOT NULL CHECK (remote <> ''),
    project_id uuid        NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    -- Within a namespace a remote names one project.
    PRIMARY KEY (namespace, remote),
    FOREIGN KEY (project_id, namespace) REFERENCES projects (id, namespace)
);

CREATE INDEX project_remotes_by_project ON project_remotes (project_id);

-- Where a project's working tree sits on a machine. A folder that is later
-- used for another repository gets a new row: the newest row for a folder wins.
CREATE TABLE project_roots (
    -- UUIDv7, so the newest row for a folder is the one with the greatest id.
    id         uuid        PRIMARY KEY DEFAULT uuidv7(),
    created_at timestamptz NOT NULL DEFAULT now(),
    project_id uuid        NOT NULL REFERENCES projects (id),
    machine    text        NOT NULL CHECK (machine <> ''),
    path       text        NOT NULL CHECK (path <> '')
);

CREATE INDEX project_roots_by_place ON project_roots (machine, path, id DESC);

-- One conversation in a host. The id is the kernel's own and is handed to the
-- session, which may pass it back on a later call.
CREATE TABLE sessions (
    id           uuid        PRIMARY KEY,
    created_at   timestamptz NOT NULL DEFAULT now(),
    namespace    text        NOT NULL CHECK (namespace <> ''),
    -- Empty outside any repository.
    project_id   uuid,
    host         text        NOT NULL CHECK (host <> ''),
    machine      text        NOT NULL CHECK (machine <> ''),
    -- The host's own id for the session. A host that resumes or compacts a
    -- session announces it again under the same id, and gets the same row.
    host_session text        NOT NULL CHECK (host_session <> ''),
    -- The namespace is part of it: a machine whose token is changed to another
    -- namespace must never be handed back a session of the old one.
    UNIQUE (namespace, machine, host, host_session),
    FOREIGN KEY (project_id, namespace) REFERENCES projects (id, namespace)
);

GRANT SELECT, INSERT ON projects, project_remotes, project_roots, sessions TO daimonion_registry;
